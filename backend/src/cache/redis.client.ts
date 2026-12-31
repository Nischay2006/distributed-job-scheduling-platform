import Redis from 'ioredis';
import { redisEnv } from '../config/redis-env';
import { logger } from '../utils/logger';

let client: Redis | null = null;
let lastErrorLoggedAt = 0;

function logRedisErrorThrottled(message: string, err: unknown): void {
  const now = Date.now();
  if (now - lastErrorLoggedAt < 10_000) {
    return;
  }
  lastErrorLoggedAt = now;
  const errMsg = err instanceof Error ? err.message : String(err);
  logger.warn(message, { err: errMsg });
}

/**
 * Returns a shared Redis client configured for graceful degradation.
 * Never throws on startup if Redis is temporarily unavailable.
 */
export function getRedisClient(): Redis | null {
  if (!redisEnv.REDIS_ENABLED) {
    return null;
  }

  if (client) {
    return client;
  }

  const instance = new Redis(redisEnv.REDIS_URL, {
    keyPrefix: redisEnv.REDIS_KEY_PREFIX,
    connectTimeout: redisEnv.REDIS_CONNECT_TIMEOUT_MS,
    lazyConnect: true,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 1,
    retryStrategy: (times) => Math.min(times * 500, 5000),
  });

  instance.on('ready', () => {
    logger.info('Redis client connected and ready');
  });

  instance.on('error', (err) => {
    logRedisErrorThrottled('Redis error (degrading gracefully)', err);
  });

  instance.on('close', () => {
    logger.debug('Redis connection closed');
  });

  client = instance;
  return client;
}

export async function connectRedis(): Promise<boolean> {
  const redis = getRedisClient();
  if (!redis) {
    return false;
  }
  if (redis.status === 'ready') {
    return true;
  }
  try {
    await redis.connect();
    return true;
  } catch (err) {
    logRedisErrorThrottled('Redis initial connect failed (continuing without cache)', err);
    return false;
  }
}

export type RedisHealthStatus = 'up' | 'degraded' | 'disabled';

export async function checkRedisHealth(): Promise<RedisHealthStatus> {
  if (!redisEnv.REDIS_ENABLED) {
    return 'disabled';
  }
  const redis = getRedisClient();
  if (!redis || redis.status !== 'ready') {
    return 'degraded';
  }
  try {
    const pong = await redis.ping();
    return pong === 'PONG' ? 'up' : 'degraded';
  } catch {
    return 'degraded';
  }
}

export async function disconnectRedis(): Promise<void> {
  if (!client) {
    return;
  }
  const active = client;
  client = null;
  try {
    if (active.status !== 'end') {
      await active.quit();
    }
    logger.info('Redis client disconnected cleanly');
  } catch {
    active.disconnect();
  }
}
