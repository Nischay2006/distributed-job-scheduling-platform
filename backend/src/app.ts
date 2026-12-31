import { OutboxEventStatus } from '@prisma/client';
import cors from 'cors';
import express, { Express } from 'express';
import helmet from 'helmet';
import { checkRedisHealth } from './cache/redis.client';
import { env } from './config/env';
import { prisma } from './db/prisma';
import { errorHandler, notFoundHandler } from './middleware/error.middleware';
import { requestIdMiddleware } from './middleware/requestId.middleware';
import { authRouter } from './modules/auth/auth.routes';
import { dlqRouter } from './modules/dlq/dlq.routes';
import { getHealth } from './modules/health/health.controller';
import { healthRouter } from './modules/health/health.routes';
import { jobRouter } from './modules/jobs/job.routes';
import { metrics } from './observability/metrics';
import { logger } from './utils/logger';

async function refreshApiGauges(): Promise<void> {
  try {
    const [statusCounts, pendingOutbox, activeDlq, redisStatus] = await Promise.all([
      prisma.job.groupBy({ by: ['status'], _count: { _all: true } }),
      prisma.outboxEvent.count({
        where: { status: { in: [OutboxEventStatus.PENDING, OutboxEventStatus.FAILED] } },
      }),
      prisma.dlqEntry.count({ where: { replayedAt: null } }),
      checkRedisHealth(),
    ]);

    for (const row of statusCounts) {
      metrics.setGauge('jobs_by_status', 'Current job counts grouped by status', row._count._all, {
        status: row.status,
      });
    }
    metrics.setGauge('outbox_pending_count', 'Unpublished outbox events waiting for Kafka', pendingOutbox);
    metrics.setGauge('dlq_active_count', 'Unreplayed dead-letter queue entries', activeDlq);
    metrics.setGauge('redis_up', 'Redis health status (1=up, 0=degraded/disabled)', redisStatus === 'up' ? 1 : 0);
  } catch (err) {
    logger.debug('Failed to refresh database metrics gauges', {
      err: err instanceof Error ? err.message : String(err),
    });
  }
}

export function createApp(): Express {
  const app = express();

  app.disable('x-powered-by');
  app.use(helmet());
  app.use(
    cors({
      origin: env.corsOrigins,
      credentials: true,
    }),
  );
  app.use(requestIdMiddleware);
  app.use(express.json({ limit: '128kb' }));

  app.use((req, res, next) => {
    const start = Date.now();
    res.on('finish', () => {
      if (req.path === '/health' || req.path === '/healthz' || req.path === '/metrics') {
        return;
      }
      metrics.incrementCounter('http_requests_total', 'HTTP requests handled by API', {
        method: req.method,
        status: res.statusCode,
      });
      logger.info('HTTP request completed', {
        requestId: req.requestId,
        correlationId: req.correlationId,
        method: req.method,
        path: req.originalUrl,
        statusCode: res.statusCode,
        durationMs: Date.now() - start,
        userId: req.user?.id,
      });
    });
    next();
  });

  // Root-level probes and Prometheus metrics endpoint
  app.use('/', healthRouter);
  app.get('/metrics', async (_req, res) => {
    await refreshApiGauges();
    res.setHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
    res.status(200).send(metrics.renderPrometheus());
  });

  // Versioned API routes
  const apiV1 = express.Router();
  apiV1.get('/health', getHealth);
  apiV1.use('/auth', authRouter);
  apiV1.use('/jobs', jobRouter);
  apiV1.use('/dlq', dlqRouter);
  app.use('/api/v1', apiV1);

  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
