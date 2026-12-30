import crypto from 'crypto';
import { Prisma } from '@prisma/client';

export interface HandlerExecutionContext {
  jobId: string;
  jobType: string;
  attemptNumber: number;
  workerId: string;
  correlationId: string;
  payload: Record<string, unknown>;
}

export interface JobHandlerErrorOptions {
  code: string;
  retryable: boolean;
}

export class JobHandlerError extends Error {
  public readonly code: string;
  public readonly retryable: boolean;

  constructor(message: string, options: JobHandlerErrorOptions) {
    super(message);
    this.name = 'JobHandlerError';
    this.code = options.code;
    this.retryable = options.retryable;
    Object.setPrototypeOf(this, JobHandlerError.prototype);
  }
}

export type JobHandler = (ctx: HandlerExecutionContext) => Promise<Prisma.InputJsonValue>;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return {};
}

/**
 * Deterministic report-generation simulation handler.
 * Accepts optional { reportId, itemCount, simulateDelayMs }.
 */
const reportGenerateHandler: JobHandler = async (ctx) => {
  const payload = asRecord(ctx.payload);
  const reportId = typeof payload.reportId === 'string' ? payload.reportId : ctx.jobId;
  const itemCount =
    typeof payload.itemCount === 'number' && Number.isFinite(payload.itemCount)
      ? Math.max(0, Math.min(100000, Math.floor(payload.itemCount)))
      : 42;
  const delayMs =
    typeof payload.simulateDelayMs === 'number' && Number.isFinite(payload.simulateDelayMs)
      ? Math.max(0, Math.min(10000, Math.floor(payload.simulateDelayMs)))
      : 100;

  if (delayMs > 0) {
    await sleep(delayMs);
  }

  const checksum = crypto
    .createHash('sha256')
    .update(`${reportId}:${itemCount}:${ctx.jobId}`)
    .digest('hex')
    .slice(0, 16);

  return {
    handler: 'report.generate',
    reportId,
    itemCount,
    checksum,
    simulatedDurationMs: delayMs,
    workerId: ctx.workerId,
  };
};

/**
 * Deterministic email-notification stub handler (does not send real emails).
 */
const emailSendHandler: JobHandler = async (ctx) => {
  const payload = asRecord(ctx.payload);
  const template = typeof payload.template === 'string' ? payload.template : 'default';
  const hasRecipient = typeof payload.to === 'string' && payload.to.includes('@');

  if (!hasRecipient) {
    throw new JobHandlerError('Invalid recipient email address in job payload', {
      code: 'INVALID_RECIPIENT',
      retryable: false,
    });
  }

  await sleep(50);

  return {
    handler: 'email.send',
    template,
    accepted: true,
    simulated: true,
    messageRef: `sim-${ctx.jobId.slice(0, 8)}-${ctx.attemptNumber}`,
  };
};

/**
 * Masks a phone number for safe storage in result summaries (keeps last 4 digits only).
 */
function maskPhoneNumber(phone: string): string {
  const suffix = phone.slice(-4);
  return `***${suffix}`;
}

/**
 * Deterministic SMS-notification stub handler (does not integrate a real SMS provider
 * or send actual SMS messages).
 * Accepts { to: string, message: string, simulateDelayMs?: number }.
 */
const smsSendHandler: JobHandler = async (ctx) => {
  const payload = asRecord(ctx.payload);
  const rawTo = typeof payload.to === 'string' ? payload.to.trim() : '';
  const normalizedTo = rawTo.replace(/[\s()-]/g, '');
  const phoneRegex = /^\+?[1-9]\d{6,14}$/;

  if (!phoneRegex.test(normalizedTo)) {
    throw new JobHandlerError('Invalid recipient phone number in job payload', {
      code: 'INVALID_PHONE_NUMBER',
      retryable: false,
    });
  }

  const rawMessage = typeof payload.message === 'string' ? payload.message.trim() : '';
  if (rawMessage.length === 0 || rawMessage.length > 1600) {
    throw new JobHandlerError('SMS message must be a non-empty string up to 1600 characters', {
      code: 'INVALID_SMS_MESSAGE',
      retryable: false,
    });
  }

  const delayMs =
    typeof payload.simulateDelayMs === 'number' && Number.isFinite(payload.simulateDelayMs)
      ? Math.max(0, Math.min(10000, Math.floor(payload.simulateDelayMs)))
      : 50;

  if (delayMs > 0) {
    await sleep(delayMs);
  }

  return {
    handler: 'sms.send',
    recipientMasked: maskPhoneNumber(normalizedTo),
    messageLength: rawMessage.length,
    accepted: true,
    simulated: true,
    messageRef: `sms-sim-${ctx.jobId.slice(0, 8)}-${ctx.attemptNumber}`,
    workerId: ctx.workerId,
  };
};

/**
 * Deterministic failure/flaky test handler for verifying retries and attempt persistence.
 * Accepts optional { failUntilAttempt, errorCode, message, retryable }.
 */
const failTestHandler: JobHandler = async (ctx) => {
  const payload = asRecord(ctx.payload);
  const failUntilAttempt =
    typeof payload.failUntilAttempt === 'number' && Number.isFinite(payload.failUntilAttempt)
      ? Math.floor(payload.failUntilAttempt)
      : Number.MAX_SAFE_INTEGER;
  const retryable = typeof payload.retryable === 'boolean' ? payload.retryable : true;
  const errorCode =
    typeof payload.errorCode === 'string' && payload.errorCode.length <= 64
      ? payload.errorCode
      : 'SIMULATED_FAILURE';
  const message =
    typeof payload.message === 'string' && payload.message.length <= 200
      ? payload.message
      : 'Deterministic simulated job failure';

  if (ctx.attemptNumber <= failUntilAttempt) {
    throw new JobHandlerError(message, { code: errorCode, retryable });
  }

  return {
    handler: 'job.fail_test',
    recoveredOnAttempt: ctx.attemptNumber,
    workerId: ctx.workerId,
  };
};

/**
 * Explicit allowlist registry of pre-registered typed handlers.
 * Arbitrary user-supplied JavaScript or shell execution is strictly prohibited.
 */
export class JobHandlerRegistry {
  private readonly handlers = new Map<string, JobHandler>();

  register(jobType: string, handler: JobHandler): void {
    this.handlers.set(jobType, handler);
  }

  get(jobType: string): JobHandler | undefined {
    return this.handlers.get(jobType);
  }

  listTypes(): string[] {
    return Array.from(this.handlers.keys()).sort();
  }
}

export function createDefaultHandlerRegistry(): JobHandlerRegistry {
  const registry = new JobHandlerRegistry();
  registry.register('report.generate', reportGenerateHandler);
  registry.register('email.send', emailSendHandler);
  registry.register('sms.send', smsSendHandler);
  registry.register('job.fail_test', failTestHandler);
  return registry;
}
