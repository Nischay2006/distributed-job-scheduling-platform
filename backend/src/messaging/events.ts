import { JobStatus } from '@prisma/client';
import { z } from 'zod';

export const JOB_READY_EVENT_TYPE = 'JOB_READY' as const;
export const JOB_STATUS_CHANGED_EVENT_TYPE = 'JOB_STATUS_CHANGED' as const;
export const JOB_DEAD_LETTERED_EVENT_TYPE = 'JOB_DEAD_LETTERED' as const;

export const jobReadyEventSchema = z.object({
  eventId: z.string().uuid(),
  eventType: z.literal(JOB_READY_EVENT_TYPE),
  jobId: z.string().uuid(),
  jobType: z.string().min(1).max(100),
  correlationId: z.string().min(1).max(128),
  scheduledAt: z.string().datetime({ offset: true }),
  occurredAt: z.string().datetime({ offset: true }),
  version: z.literal(1),
});

export const jobStatusChangedEventSchema = z.object({
  eventId: z.string().uuid(),
  eventType: z.literal(JOB_STATUS_CHANGED_EVENT_TYPE),
  jobId: z.string().uuid(),
  userId: z.string().uuid(),
  jobType: z.string().min(1).max(100),
  status: z.nativeEnum(JobStatus),
  attemptCount: z.number().int().min(0),
  maxAttempts: z.number().int().min(1),
  correlationId: z.string().min(1).max(128),
  occurredAt: z.string().datetime({ offset: true }),
  version: z.literal(1),
});

export const jobDeadLetteredEventSchema = z.object({
  eventId: z.string().uuid(),
  eventType: z.literal(JOB_DEAD_LETTERED_EVENT_TYPE),
  dlqEntryId: z.string().uuid(),
  jobId: z.string().uuid(),
  userId: z.string().uuid(),
  jobType: z.string().min(1).max(100),
  attemptNumber: z.number().int().min(0),
  workerId: z.string().nullable(),
  errorCode: z.string().min(1).max(64),
  errorMessage: z.string().max(1000),
  correlationId: z.string().min(1).max(128),
  quarantinedAt: z.string().datetime({ offset: true }),
  version: z.literal(1),
});

export type JobReadyEvent = z.infer<typeof jobReadyEventSchema>;
export type JobStatusChangedEvent = z.infer<typeof jobStatusChangedEventSchema>;
export type JobDeadLetteredEvent = z.infer<typeof jobDeadLetteredEventSchema>;

function parseEventWithSchema<T>(
  rawValue: Buffer | null,
  schema: z.ZodType<T>,
  label: string,
): { success: true; data: T } | { success: false; error: string } {
  if (!rawValue || rawValue.length === 0) {
    return { success: false, error: 'Empty Kafka message value' };
  }

  let decoded: unknown;
  try {
    decoded = JSON.parse(rawValue.toString('utf8'));
  } catch {
    return { success: false, error: 'Kafka message value is not valid JSON' };
  }

  const parsed = schema.safeParse(decoded);
  if (!parsed.success) {
    const summary = parsed.error.issues
      .map((issue) => `${issue.path.join('.') || 'root'}: ${issue.message}`)
      .join('; ');
    return { success: false, error: `Invalid ${label} payload: ${summary}` };
  }

  return { success: true, data: parsed.data };
}

export function parseJobReadyEvent(rawValue: Buffer | null) {
  return parseEventWithSchema(rawValue, jobReadyEventSchema, JOB_READY_EVENT_TYPE);
}

export function parseJobStatusChangedEvent(rawValue: Buffer | null) {
  return parseEventWithSchema(rawValue, jobStatusChangedEventSchema, JOB_STATUS_CHANGED_EVENT_TYPE);
}

export function parseJobDeadLetteredEvent(rawValue: Buffer | null) {
  return parseEventWithSchema(rawValue, jobDeadLetteredEventSchema, JOB_DEAD_LETTERED_EVENT_TYPE);
}
