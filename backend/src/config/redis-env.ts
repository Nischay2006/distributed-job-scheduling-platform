import dotenv from 'dotenv';
import { z } from 'zod';

dotenv.config();

const redisEnvSchema = z.object({
  REDIS_ENABLED: z
    .enum(['true', 'false'])
    .default('true')
    .transform((v) => v === 'true'),
  REDIS_URL: z.string().min(1).default('redis://localhost:6379'),
  REDIS_KEY_PREFIX: z.string().min(1).default('jobsched:'),
  REDIS_CACHE_TTL_SECONDS: z.coerce.number().int().min(5).max(3600).default(60),
  REDIS_CONNECT_TIMEOUT_MS: z.coerce.number().int().min(500).max(30000).default(5000),
});

const parsed = redisEnvSchema.safeParse(process.env);

if (!parsed.success) {
  const formatted = parsed.error.issues
    .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
    .join('; ');
  throw new Error(`Invalid Redis environment configuration: ${formatted}`);
}

export const redisEnv = Object.freeze(parsed.data);
export type RedisEnv = typeof redisEnv;
