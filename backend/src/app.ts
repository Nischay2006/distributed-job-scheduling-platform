import cors from 'cors';
import express, { Express } from 'express';
import helmet from 'helmet';
import { env } from './config/env';
import { errorHandler, notFoundHandler } from './middleware/error.middleware';
import { requestIdMiddleware } from './middleware/requestId.middleware';
import { authRouter } from './modules/auth/auth.routes';
import { getHealth } from './modules/health/health.controller';
import { healthRouter } from './modules/health/health.routes';
import { jobRouter } from './modules/jobs/job.routes';
import { logger } from './utils/logger';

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
      if (req.path === '/health' || req.path === '/healthz') {
        return;
      }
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

  // Root-level Kubernetes-style health & readiness probes
  app.use('/', healthRouter);

  // Versioned API routes
  const apiV1 = express.Router();
  apiV1.get('/health', getHealth);
  apiV1.use('/auth', authRouter);
  apiV1.use('/jobs', jobRouter);
  app.use('/api/v1', apiV1);

  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
