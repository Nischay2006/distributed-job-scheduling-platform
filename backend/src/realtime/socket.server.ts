import http from 'http';
import { JobStatus, UserRole } from '@prisma/client';
import jwt from 'jsonwebtoken';
import { Server as SocketIOServer, Socket } from 'socket.io';
import { env } from '../config/env';
import { metrics } from '../observability/metrics';
import { logger } from '../utils/logger';

export interface SocketUser {
  id: string;
  email: string;
  role: UserRole;
}

export interface JobUpdatePayload {
  jobId: string;
  userId: string;
  jobType: string;
  status: JobStatus;
  attemptCount: number;
  maxAttempts: number;
  correlationId: string;
  timestamp: string;
}

interface JwtPayload {
  sub: string;
  email: string;
  role: UserRole;
}

export function extractSocketToken(handshake: {
  auth?: Record<string, unknown>;
  headers?: Record<string, string | string[] | undefined>;
}): string | null {
  const authToken = handshake.auth?.token;
  if (typeof authToken === 'string' && authToken.trim().length > 0) {
    return authToken.trim();
  }

  const header = handshake.headers?.authorization;
  if (typeof header === 'string' && header.startsWith('Bearer ')) {
    const token = header.slice('Bearer '.length).trim();
    return token.length > 0 ? token : null;
  }

  return null;
}

export function verifySocketToken(token: string, secret: string = env.JWT_SECRET): SocketUser {
  const decoded = jwt.verify(token, secret) as JwtPayload;
  if (!decoded.sub || !decoded.email || !decoded.role) {
    throw new Error('Invalid socket token payload');
  }
  return {
    id: decoded.sub,
    email: decoded.email,
    role: decoded.role,
  };
}

let ioInstance: SocketIOServer | null = null;
let connectedSockets = 0;

export function attachSocketServer(httpServer: http.Server): SocketIOServer {
  const io = new SocketIOServer(httpServer, {
    cors: {
      origin: env.corsOrigins,
      credentials: true,
    },
    transports: ['websocket', 'polling'],
  });

  // Authenticate every socket connection before allowing room joins.
  io.use((socket: Socket, next) => {
    const token = extractSocketToken({
      auth: socket.handshake.auth as Record<string, unknown>,
      headers: socket.handshake.headers as Record<string, string | string[] | undefined>,
    });

    if (!token) {
      metrics.incrementCounter('socketio_auth_failures_total', 'Rejected Socket.IO auth attempts');
      next(new Error('UNAUTHORIZED'));
      return;
    }

    try {
      const user = verifySocketToken(token);
      socket.data.user = user;
      next();
    } catch {
      metrics.incrementCounter('socketio_auth_failures_total', 'Rejected Socket.IO auth attempts');
      next(new Error('UNAUTHORIZED'));
    }
  });

  io.on('connection', (socket: Socket) => {
    const user = socket.data.user as SocketUser;
    connectedSockets += 1;
    metrics.setGauge('socketio_connected_clients', 'Active authenticated Socket.IO connections', connectedSockets);

    // Strictly isolate updates: users only join their own room; admins also observe platform room.
    void socket.join(`user:${user.id}`);
    if (user.role === UserRole.ADMIN) {
      void socket.join('role:ADMIN');
    }

    logger.debug('Socket.IO client connected', {
      socketId: socket.id,
      userId: user.id,
      role: user.role,
    });

    socket.on('disconnect', (reason) => {
      connectedSockets = Math.max(0, connectedSockets - 1);
      metrics.setGauge(
        'socketio_connected_clients',
        'Active authenticated Socket.IO connections',
        connectedSockets,
      );
      logger.debug('Socket.IO client disconnected', {
        socketId: socket.id,
        userId: user.id,
        reason,
      });
    });
  });

  ioInstance = io;
  logger.info('Socket.IO server attached to HTTP server');
  return io;
}

/**
 * Emits an ephemeral job status update strictly to the owning user's room and ADMIN room.
 * Clients must never treat Socket.IO delivery as durable and should refetch on reconnect.
 */
export function emitJobUpdatedEvent(payload: JobUpdatePayload): void {
  if (!ioInstance) {
    return;
  }

  const publicEvent = {
    jobId: payload.jobId,
    jobType: payload.jobType,
    status: payload.status,
    attemptCount: payload.attemptCount,
    maxAttempts: payload.maxAttempts,
    correlationId: payload.correlationId,
    timestamp: payload.timestamp,
  };

  ioInstance
    .to(`user:${payload.userId}`)
    .to('role:ADMIN')
    .emit('job:updated', publicEvent);

  metrics.incrementCounter('socketio_events_emitted_total', 'Socket.IO job lifecycle events emitted', {
    status: payload.status,
  });
}

export async function closeSocketServer(): Promise<void> {
  if (!ioInstance) {
    return;
  }
  const active = ioInstance;
  ioInstance = null;
  connectedSockets = 0;
  await new Promise<void>((resolve) => {
    active.close(() => resolve());
  });
  logger.info('Socket.IO server closed cleanly');
}
