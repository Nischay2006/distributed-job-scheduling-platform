import { describe, expect, it } from 'vitest';
import {
  createDefaultHandlerRegistry,
  JobHandlerError,
} from '../src/worker/handler.registry';

describe('JobHandlerRegistry', () => {
  const registry = createDefaultHandlerRegistry();

  it('registers deterministic built-in handlers and rejects unknown types', () => {
    expect(registry.get('report.generate')).toBeDefined();
    expect(registry.get('email.send')).toBeDefined();
    expect(registry.get('sms.send')).toBeDefined();
    expect(registry.get('job.fail_test')).toBeDefined();
    expect(registry.get('exec.shell')).toBeUndefined();
    expect(registry.get('unknown.type')).toBeUndefined();
  });

  it('runs report.generate deterministically', async () => {
    const handler = registry.get('report.generate')!;
    const result = (await handler({
      jobId: '11111111-1111-1111-1111-111111111111',
      jobType: 'report.generate',
      attemptNumber: 1,
      workerId: 'worker-test-1',
      correlationId: 'corr-1',
      payload: { reportId: 'monthly-sales', itemCount: 10, simulateDelayMs: 0 },
    })) as Record<string, unknown>;

    expect(result.handler).toBe('report.generate');
    expect(result.reportId).toBe('monthly-sales');
    expect(result.itemCount).toBe(10);
    expect(typeof result.checksum).toBe('string');
  });

  it('fails non-retryably on invalid email.send payload', async () => {
    const handler = registry.get('email.send')!;
    await expect(
      handler({
        jobId: '22222222-2222-2222-2222-222222222222',
        jobType: 'email.send',
        attemptNumber: 1,
        workerId: 'worker-test-1',
        correlationId: 'corr-2',
        payload: { to: 'not-an-email' },
      }),
    ).rejects.toMatchObject({
      code: 'INVALID_RECIPIENT',
      retryable: false,
    });
  });

  it('runs sms.send mock handler successfully with masked recipient', async () => {
    const handler = registry.get('sms.send')!;
    const result = (await handler({
      jobId: '44444444-4444-4444-4444-444444444444',
      jobType: 'sms.send',
      attemptNumber: 1,
      workerId: 'worker-test-1',
      correlationId: 'corr-4',
      payload: {
        to: '+1 (555) 123-4567',
        message: 'Your job finished successfully.',
        simulateDelayMs: 0,
      },
    })) as Record<string, unknown>;

    expect(result.handler).toBe('sms.send');
    expect(result.recipientMasked).toBe('***4567');
    expect(result.messageLength).toBe(31);
    expect(result.accepted).toBe(true);
    expect(result.simulated).toBe(true);
    expect(result.messageRef).toBe('sms-sim-44444444-1');
    expect(result.workerId).toBe('worker-test-1');
  });

  it('fails non-retryably on invalid sms.send payloads', async () => {
    const handler = registry.get('sms.send')!;
    await expect(
      handler({
        jobId: '55555555-5555-5555-5555-555555555555',
        jobType: 'sms.send',
        attemptNumber: 1,
        workerId: 'worker-test-1',
        correlationId: 'corr-5',
        payload: { to: 'abc', message: 'Hello' },
      }),
    ).rejects.toMatchObject({
      code: 'INVALID_PHONE_NUMBER',
      retryable: false,
    });

    await expect(
      handler({
        jobId: '66666666-6666-6666-6666-666666666666',
        jobType: 'sms.send',
        attemptNumber: 1,
        workerId: 'worker-test-1',
        correlationId: 'corr-6',
        payload: { to: '+15551234567', message: '   ' },
      }),
    ).rejects.toMatchObject({
      code: 'INVALID_SMS_MESSAGE',
      retryable: false,
    });

    await expect(
      handler({
        jobId: '77777777-7777-7777-7777-777777777777',
        jobType: 'sms.send',
        attemptNumber: 1,
        workerId: 'worker-test-1',
        correlationId: 'corr-7',
        payload: { to: '+15551234567', message: 'a'.repeat(1601) },
      }),
    ).rejects.toMatchObject({
      code: 'INVALID_SMS_MESSAGE',
      retryable: false,
    });
  });

  it('recovers job.fail_test after failUntilAttempt', async () => {
    const handler = registry.get('job.fail_test')!;
    await expect(
      handler({
        jobId: '33333333-3333-3333-3333-333333333333',
        jobType: 'job.fail_test',
        attemptNumber: 1,
        workerId: 'worker-test-1',
        correlationId: 'corr-3',
        payload: { failUntilAttempt: 1, retryable: true },
      }),
    ).rejects.toBeInstanceOf(JobHandlerError);

    const recovered = (await handler({
      jobId: '33333333-3333-3333-3333-333333333333',
      jobType: 'job.fail_test',
      attemptNumber: 2,
      workerId: 'worker-test-1',
      correlationId: 'corr-3',
      payload: { failUntilAttempt: 1, retryable: true },
    })) as Record<string, unknown>;

    expect(recovered.recoveredOnAttempt).toBe(2);
  });
});
