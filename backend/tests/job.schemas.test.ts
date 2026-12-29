import { ScheduleType } from '@prisma/client';
import { describe, expect, it } from 'vitest';
import { createJobSchema, listJobsQuerySchema } from '../src/modules/jobs/job.schemas';

describe('Job validation schemas', () => {
  it('accepts a valid immediate job', () => {
    const result = createJobSchema.safeParse({
      jobType: 'email.send',
      payload: { to: 'alice@example.com' },
    });
    expect(result.success).toBe(true);
    if (result.success) {
      expect(result.data.scheduleType).toBe(ScheduleType.IMMEDIATE);
      expect(result.data.maxAttempts).toBe(3);
      expect(result.data.timeoutSeconds).toBe(30);
    }
  });

  it('accepts a valid delayed job with a future timestamp', () => {
    const future = new Date(Date.now() + 60 * 60 * 1000).toISOString();
    const result = createJobSchema.safeParse({
      jobType: 'report.generate',
      payload: { reportId: 'r-1' },
      scheduleType: ScheduleType.DELAYED,
      scheduledAt: future,
      idempotencyKey: 'report-r1-2026',
    });
    expect(result.success).toBe(true);
  });

  it('rejects a delayed job without scheduledAt or with a past timestamp', () => {
    const missing = createJobSchema.safeParse({
      jobType: 'report.generate',
      payload: {},
      scheduleType: ScheduleType.DELAYED,
    });
    expect(missing.success).toBe(false);

    const past = createJobSchema.safeParse({
      jobType: 'report.generate',
      payload: {},
      scheduleType: ScheduleType.DELAYED,
      scheduledAt: new Date(Date.now() - 60_000).toISOString(),
    });
    expect(past.success).toBe(false);
  });

  it('rejects invalid jobType and oversized payloads', () => {
    const badType = createJobSchema.safeParse({
      jobType: 'invalid job type!',
      payload: {},
    });
    expect(badType.success).toBe(false);

    const hugePayload = createJobSchema.safeParse({
      jobType: 'email.send',
      payload: { blob: 'x'.repeat(70 * 1024) },
    });
    expect(hugePayload.success).toBe(false);
  });

  it('applies pagination defaults and bounds on list query', () => {
    const defaults = listJobsQuerySchema.parse({});
    expect(defaults.page).toBe(1);
    expect(defaults.limit).toBe(20);

    const tooLarge = listJobsQuerySchema.safeParse({ limit: 500 });
    expect(tooLarge.success).toBe(false);
  });
});
