import { JobStatus } from '@prisma/client';
import { describe, expect, it, vi } from 'vitest';
import { CachedJobStatus, JobStatusCache, RedisLike } from '../src/cache/job-status-cache';

const sampleSnapshot: CachedJobStatus = {
  jobId: '11111111-1111-1111-1111-111111111111',
  userId: '22222222-2222-2222-2222-222222222222',
  status: JobStatus.SCHEDULED,
  attemptCount: 0,
  maxAttempts: 3,
  updatedAt: '2026-12-31T00:00:00.000Z',
  correlationId: 'corr-1',
};

describe('JobStatusCache', () => {
  it('stores, reads, and invalidates cached job status with TTL', async () => {
    const store = new Map<string, string>();
    const fakeRedis: RedisLike = {
      status: 'ready',
      get: vi.fn(async (key: string) => store.get(key) ?? null),
      set: vi.fn(async (key: string, value: string) => {
        store.set(key, value);
        return 'OK';
      }),
      del: vi.fn(async (...keys: string[]) => {
        let deleted = 0;
        for (const k of keys) {
          if (store.delete(k)) deleted += 1;
        }
        return deleted;
      }),
    };

    const cache = new JobStatusCache(60, () => fakeRedis);

    expect(await cache.get(sampleSnapshot.jobId)).toBeNull();
    await cache.set(sampleSnapshot);
    expect(fakeRedis.set).toHaveBeenCalledWith(
      `job:status:${sampleSnapshot.jobId}`,
      JSON.stringify(sampleSnapshot),
      'EX',
      60,
    );
    expect(await cache.get(sampleSnapshot.jobId)).toEqual(sampleSnapshot);

    await cache.invalidate(sampleSnapshot.jobId);
    expect(await cache.get(sampleSnapshot.jobId)).toBeNull();
  });

  it('degrades gracefully when Redis is unavailable or throws', async () => {
    const offlineCache = new JobStatusCache(60, () => null);
    expect(await offlineCache.get(sampleSnapshot.jobId)).toBeNull();
    await expect(offlineCache.set(sampleSnapshot)).resolves.toBeUndefined();
    await expect(offlineCache.invalidate(sampleSnapshot.jobId)).resolves.toBeUndefined();

    const failingRedis: RedisLike = {
      status: 'ready',
      get: vi.fn(async () => {
        throw new Error('Redis read timeout');
      }),
      set: vi.fn(async () => {
        throw new Error('Redis write error');
      }),
      del: vi.fn(async () => {
        throw new Error('Redis del error');
      }),
    };

    const errorCache = new JobStatusCache(60, () => failingRedis);
    expect(await errorCache.get(sampleSnapshot.jobId)).toBeNull();
    await expect(errorCache.set(sampleSnapshot)).resolves.toBeUndefined();
    await expect(errorCache.invalidate(sampleSnapshot.jobId)).resolves.toBeUndefined();
  });
});
