import http from 'http';
import { createApp } from './app';
import { connectRedis, disconnectRedis } from './cache/redis.client';
import { env } from './config/env';
import { disconnectDatabase } from './db/prisma';
import { attachSocketServer, closeSocketServer } from './realtime/socket.server';
import { startStatusEventBridge, stopStatusEventBridge } from './realtime/status-event-bridge';
import { logger } from './utils/logger';

const app = createApp();
const server = http.createServer(app);
attachSocketServer(server);

let isShuttingDown = false;
let bridgeRetryTimer: NodeJS.Timeout | null = null;

async function startBridgeWithRetry(attempt = 1): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  try {
    await startStatusEventBridge();
  } catch (err) {
    const delayMs = Math.min(30_000, attempt * 3_000);
    logger.warn('Kafka status event bridge unavailable; retrying later (API remains online)', {
      attempt,
      retryInMs: delayMs,
      err: err instanceof Error ? err.message : String(err),
    });
    bridgeRetryTimer = setTimeout(() => {
      void startBridgeWithRetry(attempt + 1);
    }, delayMs);
    bridgeRetryTimer.unref();
  }
}

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;

  if (bridgeRetryTimer) {
    clearTimeout(bridgeRetryTimer);
    bridgeRetryTimer = null;
  }

  logger.info('Graceful shutdown initiated', { signal });

  const forceExitTimer = setTimeout(() => {
    logger.error('Forced shutdown after timeout');
    process.exit(1);
  }, 10_000);
  forceExitTimer.unref();

  try {
    await stopStatusEventBridge();
    await closeSocketServer();
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
    await disconnectRedis();
    await disconnectDatabase();
    logger.info('API server shut down cleanly');
    process.exit(0);
  } catch (err) {
    logger.error('Error during API shutdown', { err });
    process.exit(1);
  }
}

async function start(): Promise<void> {
  await connectRedis();
  server.listen(env.PORT, () => {
    logger.info('Backend API + Socket.IO server started', {
      port: env.PORT,
      environment: env.NODE_ENV,
    });
  });
  void startBridgeWithRetry();
}

process.on('SIGINT', () => {
  void shutdown('SIGINT');
});
process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});

start().catch((err) => {
  logger.error('API server failed to start', { err });
  process.exit(1);
});
