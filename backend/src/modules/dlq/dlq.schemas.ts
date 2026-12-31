import { z } from 'zod';

export const listDlqQuerySchema = z.object({
  page: z.coerce.number().int().min(1).default(1),
  limit: z.coerce.number().int().min(1).max(100).default(20),
  includeReplayed: z
    .enum(['true', 'false'])
    .default('false')
    .transform((v) => v === 'true'),
});

export const replayJobBodySchema = z
  .object({
    additionalAttempts: z.coerce.number().int().min(1).max(10).default(3),
    idempotencyKey: z.string().trim().min(1).max(128).optional(),
  })
  .default({});

export type ListDlqQuery = z.infer<typeof listDlqQuerySchema>;
export type ReplayJobInput = z.infer<typeof replayJobBodySchema>;
