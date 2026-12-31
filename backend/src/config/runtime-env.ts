import crypto from 'crypto';
import dotenv from 'dotenv';
import os from 'os';
import { z } from 'zod';

dotenv.config();

const defaultInstanceId = (prefix: string) =>
  `${prefix}-${os.hostname()}-${crypto.randomUUID().slice(0, 8)}`;

const runtimeEnvSchema = z
  .object({
    // Scheduler settings
    SCHEDULER_ID: z.string().min(1).optional(),
    SCHEDULER_POLL_INTERVAL_MS: z.coerce.number().int().min(200).max(60000).default(2000),
    SCHEDULER_BATCH_SIZE: z.coerce.number().int().min(1).max(500).default(25),
    ENABLE_RECOVERY_SWEEPER: z
      .enum(['true', 'false'])
      .default('true')
      .transform((v) => v === 'true'),
    RECOVERY_POLL_INTERVAL_MS: z.coerce.number().int().min(1000).max(300000).default(15000),
    RECOVERY_BATCH_SIZE: z.coerce.number().int().min(1).max(200).default(25),
    RETRY_BASE_DELAY_MS: z.coerce.number().int().min(100).max(600000).default(5000),
    RETRY_MAX_DELAY_MS: z.coerce.number().int().min(1000).max(3600000).default(60000),
    RETRY_JITTER_RATIO: z.coerce.number().min(0).max(1).default(0.25),

    // Outbox publisher settings
    OUTBOX_PUBLISHER_ID: z.string().min(1).optional(),
    OUTBOX_POLL_INTERVAL_MS: z.coerce.number().int().min(200).max(60000).default(1500),
    OUTBOX_BATCH_SIZE: z.coerce.number().int().min(1).max(500).default(25),
    OUTBOX_CLAIM_LEASE_MS: z.coerce.number().int().min(5000).max(300000).default(30000),
    OUTBOX_RETRY_BASE_DELAY_MS: z.coerce.number().int().min(500).max(60000).default(2000),
    OUTBOX_RETRY_MAX_DELAY_MS: z.coerce.number().int().min(1000).max(300000).default(60000),

    // Worker settings
    WORKER_ID: z.string().min(1).optional(),
    WORKER_LEASE_MS: z.coerce.number().int().min(10000).max(600000).default(60000),
    WORKER_HEARTBEAT_INTERVAL_MS: z.coerce.number().int().min(1000).max(300000).optional(),
    WORKER_MAX_CONCURRENCY: z.coerce.number().int().min(1).max(32).default(1),

    // Optional lightweight metrics HTTP ports for background processes (0 disables)
    METRICS_PORT: z.coerce.number().int().min(0).max(65535).default(0),
  })
  .superRefine((data, ctx) => {
    if (
      data.WORKER_HEARTBEAT_INTERVAL_MS !== undefined &&
      data.WORKER_HEARTBEAT_INTERVAL_MS >= data.WORKER_LEASE_MS
    ) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['WORKER_HEARTBEAT_INTERVAL_MS'],
        message: 'WORKER_HEARTBEAT_INTERVAL_MS must be strictly less than WORKER_LEASE_MS',
      });
    }
  });

const parsed = runtimeEnvSchema.safeParse(process.env);

if (!parsed.success) {
  const formatted = parsed.error.issues
    .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
    .join('; ');
  throw new Error(`Invalid runtime environment configuration: ${formatted}`);
}

const heartbeatIntervalMs =
  parsed.data.WORKER_HEARTBEAT_INTERVAL_MS ??
  Math.max(1000, Math.min(15000, Math.floor(parsed.data.WORKER_LEASE_MS / 3)));

export const runtimeEnv = Object.freeze({
  ...parsed.data,
  schedulerId: parsed.data.SCHEDULER_ID ?? defaultInstanceId('scheduler'),
  outboxPublisherId: parsed.data.OUTBOX_PUBLISHER_ID ?? defaultInstanceId('outbox'),
  workerId: parsed.data.WORKER_ID ?? defaultInstanceId('worker'),
  workerHeartbeatIntervalMs: heartbeatIntervalMs,
});

export type RuntimeEnv = typeof runtimeEnv;
