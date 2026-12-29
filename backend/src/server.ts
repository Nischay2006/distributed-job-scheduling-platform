import http from 'http';
import { createApp } from './app';
import { env } from './config/env';
import { disconnectDatabase } from './db/prisma';
import { logger } from './utils/logger';

const app = createApp();
// Explicit http.Server wrapper prepares the seam for Socket.IO attachment on Day 5.
const server = http.createServer(app);

let isShuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;

  logger.info('Graceful shutdown initiated', { signal });

  server.close(async (closeErr) => {
    if (closeErr) {
      logger.error('Error closing HTTP server', { err: closeErr });
    }
    try {
      await disconnectDatabase();
      logger.info('Database disconnected cleanly');
      process.exit(closeErr ? 1 : 0);
    } catch (dbErr) {
      logger.error('Error disconnecting database', { err: dbErr });
      process.exit(1);
    }
  });

  setTimeout(() => {
    logger.error('Forced shutdown after timeout');
    process.exit(1);
  }, 10_000).unref();
}

server.listen(env.PORT, () => {
  logger.info('Backend API server started', {
    port: env.PORT,
    environment: env.NODE_ENV,
  });
});

process.on('SIGINT', () => {
  void shutdown('SIGINT');
});
process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});
