import crypto from 'crypto';
import { describe, expect, it } from 'vitest';
import { JOB_READY_EVENT_TYPE, parseJobReadyEvent } from '../src/messaging/events';

describe('JOB_READY event validation', () => {
  it('parses a valid JOB_READY message', () => {
    const now = new Date().toISOString();
    const payload = {
      eventId: crypto.randomUUID(),
      eventType: JOB_READY_EVENT_TYPE,
      jobId: crypto.randomUUID(),
      jobType: 'report.generate',
      correlationId: crypto.randomUUID(),
      scheduledAt: now,
      occurredAt: now,
      version: 1,
    };

    const parsed = parseJobReadyEvent(Buffer.from(JSON.stringify(payload)));
    expect(parsed.success).toBe(true);
    if (parsed.success) {
      expect(parsed.data.jobId).toBe(payload.jobId);
      expect(parsed.data.eventType).toBe(JOB_READY_EVENT_TYPE);
    }
  });

  it('rejects empty, malformed JSON, and schema-invalid messages', () => {
    expect(parseJobReadyEvent(null).success).toBe(false);
    expect(parseJobReadyEvent(Buffer.from('')).success).toBe(false);
    expect(parseJobReadyEvent(Buffer.from('{not-json')).success).toBe(false);
    expect(
      parseJobReadyEvent(
        Buffer.from(JSON.stringify({ eventType: 'WRONG', jobId: 'not-a-uuid' })),
      ).success,
    ).toBe(false);
  });
});
