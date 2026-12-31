import { JobStatus } from '@prisma/client';
import { redisEnv } from '../config/redis-env';
import { metrics } from '../observability/metrics';
import { logger } from '../utils/logger';
import { getRedisClient } from './redis.client';

export interface CachedJobStatus {
  jobId: string;
  userId: string;
  status: JobStatus;
  attemptCount: number;
  maxAttempts: number;
  updatedAt: string;
  correlationId: string;
}

export interface RedisLike {
  status: string;
  get(key: string): Promise<string | null>;
  set(key: string, value: string, mode: 'EX', ttlSeconds: number): Promise<unknown>;
  del(...keys: string[]): Promise<number>;
}

const jobStatusKey = (jobId: string) => `job:status:${jobId}`;
const workerHeartbeatKey = (workerId: string) => `worker:heartbeat:${workerId}`;

/**
 * Ephemeral cache for job status snapshots.
 * PostgreSQL remains the single source of truth; every Redis failure degrades silently.
 */
export class JobStatusCache {
  constructor(
    private readonly ttlSeconds: number = redisEnv.REDIS_CACHE_TTL_SECONDS,
    private readonly clientProvider: () => RedisLike | null = getRedisClient,
  ) {}

  async get(jobId: string): Promise<CachedJobStatus | null> {
    const redis = this.clientProvider();
    if (!redis || redis.status !== 'ready') {
      return null;
    }

    try {
      const raw = await redis.get(jobStatusKey(jobId));
      if (!raw) {
        metrics.incrementCounter('job_cache_requests_total', 'Job status cache lookups', {
          result: 'miss',
        });
        return null;
      }
      metrics.incrementCounter('job_cache_requests_total', 'Job status cache lookups', {
        result: 'hit',
      });
      return JSON.parse(raw) as CachedJobStatus;
    } catch (err) {
      metrics.incrementCounter('job_cache_requests_total', 'Job status cache lookups', {
        result: 'error',
      });
      logger.debug('Redis cache read failed; falling back to PostgreSQL', {
        jobId,
        err: err instanceof Error ? err.message : String(err),
      });
      return null;
    }
  }

  async set(snapshot: CachedJobStatus): Promise<void> {
    const redis = this.clientProvider();
    if (!redis || redis.status !== 'ready') {
      return;
    }

    try {
      await redis.set(jobStatusKey(snapshot.jobId), JSON.stringify(snapshot), 'EX', this.ttlSeconds);
    } catch (err) {
      metrics.incrementCounter('job_cache_requests_total', 'Job status cache lookups', {
        result: 'error',
      });
      logger.debug('Redis cache write failed (non-fatal)', {
        jobId: snapshot.jobId,
        err: err instanceof Error ? err.message : String(err),
      });
    }
  }

  async invalidate(jobId: string): Promise<void> {
    const redis = this.clientProvider();
    if (!redis || redis.status !== 'ready') {
      return;
    }

    try {
      await redis.del(jobStatusKey(jobId));
      metrics.incrementCounter('job_cache_invalidations_total', 'Job status cache invalidations');
    } catch (err) {
      logger.debug('Redis cache invalidation failed (non-fatal)', {
        jobId,
        err: err instanceof Error ? err.message : String(err),
      });
    }
  }

  /**
   * Optional short-TTL worker presence snapshot for operational visibility only.
   * Never used as lease ownership authority (PostgreSQL owns leases).
   */
  async recordWorkerHeartbeat(workerId: string, activeJobId: string, ttlSeconds: number): Promise<void> {
    const redis = this.clientProvider();
    if (!redis || redis.status !== 'ready') {
      return;
    }

    try {
      await redis.set(
        workerHeartbeatKey(workerId),
        JSON.stringify({
          workerId,
          activeJobId,
          lastSeenAt: new Date().toISOString(),
        }),
        'EX',
        Math.max(5, Math.ceil(ttlSeconds)),
      );
    } catch (err) {
      logger.debug('Redis worker heartbeat snapshot failed (non-fatal)', {
        workerId,
        err: err instanceof Error ? err.message : String(err),
      });
    }
  }
}

export const jobStatusCache = new JobStatusCache();
