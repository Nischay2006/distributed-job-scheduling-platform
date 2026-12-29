import { Request, Response } from 'express';
import { env } from '../../config/env';
import { prisma } from '../../db/prisma';
import { logger } from '../../utils/logger';

export function getHealth(_req: Request, res: Response): void {
  res.status(200).json({
    status: 'ok',
    service: env.SERVICE_NAME,
    environment: env.NODE_ENV,
    timestamp: new Date().toISOString(),
    uptimeSeconds: Math.round(process.uptime() * 100) / 100,
  });
}

export async function getReadiness(req: Request, res: Response): Promise<void> {
  try {
    await prisma.$queryRaw`SELECT 1`;
    res.status(200).json({
      status: 'ready',
      service: env.SERVICE_NAME,
      checks: {
        database: 'up',
      },
      timestamp: new Date().toISOString(),
    });
  } catch (err) {
    logger.error('Readiness check failed: database unreachable', {
      requestId: req.requestId,
      err,
    });
    res.status(503).json({
      status: 'not_ready',
      service: env.SERVICE_NAME,
      checks: {
        database: 'down',
      },
      timestamp: new Date().toISOString(),
    });
  }
}
