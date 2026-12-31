import { Request, Response } from 'express';
import { checkRedisHealth } from '../../cache/redis.client';
import { env } from '../../config/env';
import { prisma } from '../../db/prisma';
import { checkKafkaHealth } from '../../messaging/kafka.admin';
import { createKafkaClient } from '../../messaging/kafka.client';
import { logger } from '../../utils/logger';

let cachedKafkaCheck: { status: 'up' | 'down'; checkedAt: number } | null = null;
const KAFKA_CHECK_CACHE_MS = 10_000;

async function getKafkaStatus(): Promise<'up' | 'down'> {
  const now = Date.now();
  if (cachedKafkaCheck && now - cachedKafkaCheck.checkedAt < KAFKA_CHECK_CACHE_MS) {
    return cachedKafkaCheck.status;
  }

  const kafka = createKafkaClient('health-check');
  const status = await checkKafkaHealth(kafka);
  cachedKafkaCheck = { status, checkedAt: now };
  return status;
}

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
  let dbStatus: 'up' | 'down' = 'up';
  try {
    await prisma.$queryRaw`SELECT 1`;
  } catch (err) {
    dbStatus = 'down';
    logger.error('Readiness check failed: database unreachable', {
      requestId: req.requestId,
      err,
    });
  }

  const [redisStatus, kafkaStatus] = await Promise.all([
    checkRedisHealth(),
    getKafkaStatus(),
  ]);

  // PostgreSQL is the durable source of truth: API stays ready even if Redis degrades.
  const isReady = dbStatus === 'up';
  const overallStatus = !isReady
    ? 'not_ready'
    : redisStatus === 'degraded' || kafkaStatus === 'down'
      ? 'degraded'
      : 'ready';

  res.status(isReady ? 200 : 503).json({
    status: overallStatus,
    service: env.SERVICE_NAME,
    checks: {
      database: dbStatus,
      redis: redisStatus,
      kafka: kafkaStatus,
    },
    timestamp: new Date().toISOString(),
  });
}
