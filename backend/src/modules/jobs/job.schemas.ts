import { JobStatus, ScheduleType } from '@prisma/client';
import { z } from 'zod';

const MAX_PAYLOAD_BYTES = 64 * 1024; // 64 KB limit (EXE-02)

const jobTypeRegex = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,99}$/;

export const jobIdParamsSchema = z.object({
  id: z.string().uuid('Job ID must be a valid UUID'),
});

export const createJobSchema = z
  .object({
    jobType: z
      .string()
      .trim()
      .min(1, 'jobType is required')
      .max(100, 'jobType must not exceed 100 characters')
      .regex(jobTypeRegex, 'jobType may only contain letters, numbers, dots, underscores, and hyphens'),
    payload: z
      .record(z.unknown())
      .refine((value) => Buffer.byteLength(JSON.stringify(value), 'utf8') <= MAX_PAYLOAD_BYTES, {
        message: 'payload must not exceed 64 KB when serialized',
      }),
    scheduleType: z
      .enum([ScheduleType.IMMEDIATE, ScheduleType.DELAYED])
      .default(ScheduleType.IMMEDIATE),
    scheduledAt: z.string().datetime({ offset: true }).optional(),
    priority: z.coerce.number().int().min(0).max(10).default(0),
    maxAttempts: z.coerce.number().int().min(1).max(10).default(3),
    timeoutSeconds: z.coerce.number().int().min(1).max(300).default(30),
    idempotencyKey: z.string().trim().min(1).max(128).optional(),
  })
  .superRefine((data, ctx) => {
    if (data.scheduleType === ScheduleType.DELAYED) {
      if (!data.scheduledAt) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ['scheduledAt'],
          message: 'scheduledAt is required when scheduleType is DELAYED',
        });
        return;
      }
      const scheduledTime = new Date(data.scheduledAt).getTime();
      if (scheduledTime <= Date.now()) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          path: ['scheduledAt'],
          message: 'scheduledAt must be a future timestamp for DELAYED jobs',
        });
      }
    }
    if (data.scheduleType === ScheduleType.IMMEDIATE && data.scheduledAt) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['scheduledAt'],
        message: 'scheduledAt should not be provided for IMMEDIATE jobs',
      });
    }
  });

export const listJobsQuerySchema = z.object({
  status: z.nativeEnum(JobStatus).optional(),
  jobType: z.string().trim().min(1).max(100).optional(),
  page: z.coerce.number().int().min(1).default(1),
  limit: z.coerce.number().int().min(1).max(100).default(20),
});

export type CreateJobInput = z.infer<typeof createJobSchema>;
export type ListJobsQuery = z.infer<typeof listJobsQuerySchema>;
