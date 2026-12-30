import { z } from 'zod';

export const JOB_READY_EVENT_TYPE = 'JOB_READY' as const;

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

export type JobReadyEvent = z.infer<typeof jobReadyEventSchema>;

export function parseJobReadyEvent(rawValue: Buffer | null): {
  success: true;
  data: JobReadyEvent;
} | {
  success: false;
  error: string;
} {
  if (!rawValue || rawValue.length === 0) {
    return { success: false, error: 'Empty Kafka message value' };
  }

  let decoded: unknown;
  try {
    decoded = JSON.parse(rawValue.toString('utf8'));
  } catch {
    return { success: false, error: 'Kafka message value is not valid JSON' };
  }

  const parsed = jobReadyEventSchema.safeParse(decoded);
  if (!parsed.success) {
    const summary = parsed.error.issues
      .map((issue) => `${issue.path.join('.') || 'root'}: ${issue.message}`)
      .join('; ');
    return { success: false, error: `Invalid JOB_READY payload: ${summary}` };
  }

  return { success: true, data: parsed.data };
}
