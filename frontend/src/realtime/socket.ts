import { io, Socket } from 'socket.io-client';
import { getStoredToken } from '../api/client';

const DEFAULT_API_BASE = 'http://localhost:4000/api/v1';

function deriveSocketUrl(): string {
  const configured = import.meta.env.VITE_SOCKET_URL?.trim();
  if (configured) {
    return configured;
  }
  const apiBase = import.meta.env.VITE_API_BASE_URL?.trim() || DEFAULT_API_BASE;
  return apiBase.replace(/\/api\/v1\/?$/, '');
}

let socket: Socket | null = null;

export function getRealtimeSocket(): Socket | null {
  const token = getStoredToken();
  if (!token) {
    return null;
  }

  if (socket) {
    socket.auth = { token };
    return socket;
  }

  socket = io(deriveSocketUrl(), {
    auth: { token },
    transports: ['websocket', 'polling'],
    reconnection: true,
    reconnectionDelay: 1000,
    reconnectionDelayMax: 10000,
  });

  return socket;
}

export function disconnectRealtimeSocket(): void {
  if (!socket) {
    return;
  }
  socket.disconnect();
  socket = null;
}
