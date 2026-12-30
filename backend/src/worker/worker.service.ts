import { AttemptStatus, JobStatus, Prisma } from '@prisma/client';
import { prisma } from '../db/prisma';
import { parseJobReadyEvent } from '../messaging/events';
import { ConsumedMessageContext } from '../messaging/kafka.consumer';
import { computeRetryDelayMs } from '../scheduler/scheduler.service';
import { logger } from '../utils/logger';
import {
  createDefaultHandlerRegistry,
  JobHandlerError,
  JobHandlerRegistry,
} from './handler.registry';

interface ClaimedJobRow {
  id: string;
  job_type: string;
  payload: Prisma.JsonValue;
  correlation_id: string;
  attempt_count: number;
  max_attempts: number;
  timeout_seconds: number;
  fencing_token: number;
}

export type ClaimExecutionResult =
  | {
      status: 'CLAIMED';
      job: ClaimedJobRow;
      attemptId: string;
    }
  | {
      status: 'SKIPPED';
      reason: string;
      currentStatus?: JobStatus;
    };

export class ExecutionTimeoutError extends Error {
  constructor(timeoutSeconds: number) {
    super(`Job execution timed out after ${timeoutSeconds} seconds`);
    this.name = 'ExecutionTimeoutError';
  }
}

async function runWithTimeout<T>(promise: Promise<T>, timeoutSeconds: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new ExecutionTimeoutError(timeoutSeconds)), timeoutSeconds * 1000);
        timer.unref();
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

export class WorkerExecutionService {
  constructor(
    private readonly options: {
      workerId: string;
      leaseMs: number;
      retryBaseDelayMs: number;
      retryMaxDelayMs: number;
    },
    private readonly registry: JobHandlerRegistry = createDefaultHandlerRegistry(),
  ) {}

  /**
   * Atomically claims an eligible QUEUED job in PostgreSQL and records a RUNNING
   * JobAttempt inside the same transaction. Never trusts Kafka payload as job state.
   */
  async claimJobForExecution(jobId: string): Promise<ClaimExecutionResult> {
    const leaseExpiresAt = new Date(Date.now() + this.options.leaseMs);

    return prisma.$transaction(async (tx) => {
      const claimedRows = await tx.$queryRaw<ClaimedJobRow[]>`
        UPDATE "jobs"
        SET status = 'RUNNING'::"job_status",
            attempt_count = attempt_count + 1,
            lease_owner = ${this.options.workerId},
            lease_expires_at = ${leaseExpiresAt},
            fencing_token = fencing_token + 1,
            version = version + 1,
            updated_at = NOW()
        WHERE id = ${jobId}::uuid
          AND status = 'QUEUED'::"job_status"
          AND cancel_requested = false
        RETURNING id, job_type, payload, correlation_id, attempt_count, max_attempts, timeout_seconds, fencing_token
      `;

      const claimed = claimedRows[0];
      if (!claimed) {
        const existing = await tx.job.findUnique({
          where: { id: jobId },
          select: { status: true, cancelRequested: true, leaseOwner: true },
        });

        if (!existing) {
          return { status: 'SKIPPED', reason: 'JOB_NOT_FOUND' };
        }
        if (existing.cancelRequested) {
          return {
            status: 'SKIPPED',
            reason: 'CANCEL_REQUESTED',
            currentStatus: existing.status,
          };
        }
        return {
          status: 'SKIPPED',
          reason: `INELIGIBLE_STATUS_${existing.status}`,
          currentStatus: existing.status,
        };
      }

      const attempt = await tx.jobAttempt.create({
        data: {
          jobId: claimed.id,
          attemptNumber: claimed.attempt_count,
          workerId: this.options.workerId,
          fencingToken: claimed.fencing_token,
          status: AttemptStatus.RUNNING,
        },
        select: { id: true },
      });

      return {
        status: 'CLAIMED',
        job: claimed,
        attemptId: attempt.id,
      };
    });
  }

  /**
   * Processes a single Kafka JOB_READY message using manual offset commits:
   * 1. Parse & validate message schema (invalid message -> log & commit to avoid stalling partition).
   * 2. Perform durable PostgreSQL claim or idempotent skip decision.
   * 3. Commit Kafka offset strictly AFTER that durable DB decision (never hold open across long tasks).
   * 4. Execute handler with timeout if claimed, then persist outcome using fenced update.
   */
  async handleKafkaMessage(ctx: ConsumedMessageContext): Promise<void> {
    const parsed = parseJobReadyEvent(ctx.value);
    if (!parsed.success) {
      logger.error('Invalid Kafka job event received; skipping and committing offset', {
        workerId: this.options.workerId,
        topic: ctx.topic,
        partition: ctx.partition,
        offset: ctx.offset,
        reason: parsed.error,
      });
      await ctx.commitOffset();
      return;
    }

    const event = parsed.data;
    logger.info('Worker consumed JOB_READY event', {
      workerId: this.options.workerId,
      eventId: event.eventId,
      jobId: event.jobId,
      jobType: event.jobType,
      correlationId: event.correlationId,
      topic: ctx.topic,
      partition: ctx.partition,
      offset: ctx.offset,
    });

    // If PostgreSQL is unavailable here, this throws BEFORE commitOffset(),
    // ensuring Kafka does NOT acknowledge the message prematurely.
    const claim = await this.claimJobForExecution(event.jobId);

    if (claim.status === 'SKIPPED') {
      logger.info('Duplicate or ineligible job event detected; skipping safely', {
        workerId: this.options.workerId,
        eventId: event.eventId,
        jobId: event.jobId,
        correlationId: event.correlationId,
        reason: claim.reason,
        currentStatus: claim.currentStatus,
      });
      await ctx.commitOffset();
      return;
    }

    // Durable RUNNING claim + JobAttempt row are committed in PostgreSQL.
    // Acknowledge offset now so long-running jobs do not trigger consumer rebalances.
    await ctx.commitOffset();

    await this.executeClaimedJob(claim.job, claim.attemptId, event.eventId);
  }

  private async executeClaimedJob(
    job: ClaimedJobRow,
    attemptId: string,
    eventId: string,
  ): Promise<void> {
    const startedAtMs = Date.now();
    logger.info('Job execution started', {
      workerId: this.options.workerId,
      jobId: job.id,
      jobType: job.job_type,
      eventId,
      attemptId,
      attemptNumber: job.attempt_count,
      fencingToken: job.fencing_token,
      correlationId: job.correlation_id,
    });

    const handler = this.registry.get(job.job_type);
    if (!handler) {
      await this.finalizeFailure({
        job,
        attemptId,
        durationMs: Date.now() - startedAtMs,
        attemptStatus: AttemptStatus.FAILED,
        errorCode: 'UNKNOWN_JOB_TYPE',
        errorMessage: `No registered handler for jobType "${job.job_type}"`,
        retryable: false,
      });
      return;
    }

    const payload =
      job.payload && typeof job.payload === 'object' && !Array.isArray(job.payload)
        ? (job.payload as Record<string, unknown>)
        : {};

    try {
      const resultSummary = await runWithTimeout(
        handler({
          jobId: job.id,
          jobType: job.job_type,
          attemptNumber: job.attempt_count,
          workerId: this.options.workerId,
          correlationId: job.correlation_id,
          payload,
        }),
        job.timeout_seconds,
      );

      await this.finalizeSuccess({
        job,
        attemptId,
        durationMs: Date.now() - startedAtMs,
        resultSummary,
      });
    } catch (err) {
      const durationMs = Date.now() - startedAtMs;
      if (err instanceof ExecutionTimeoutError) {
        await this.finalizeFailure({
          job,
          attemptId,
          durationMs,
          attemptStatus: AttemptStatus.TIMED_OUT,
          errorCode: 'EXECUTION_TIMEOUT',
          errorMessage: err.message,
          retryable: true,
        });
        return;
      }

      if (err instanceof JobHandlerError) {
        await this.finalizeFailure({
          job,
          attemptId,
          durationMs,
          attemptStatus: AttemptStatus.FAILED,
          errorCode: err.code,
          errorMessage: err.message,
          retryable: err.retryable,
        });
        return;
      }

      const errorMessage = err instanceof Error ? err.message : 'Unexpected handler error';
      await this.finalizeFailure({
        job,
        attemptId,
        durationMs,
        attemptStatus: AttemptStatus.FAILED,
        errorCode: 'HANDLER_ERROR',
        errorMessage,
        retryable: true,
      });
    }
  }

  private async finalizeSuccess(params: {
    job: ClaimedJobRow;
    attemptId: string;
    durationMs: number;
    resultSummary: Prisma.InputJsonValue;
  }): Promise<void> {
    const { job, attemptId, durationMs, resultSummary } = params;

    const outcome = await prisma.$transaction(async (tx) => {
      // Lock the job row with FOR UPDATE so recovery sweeper cannot interleave
      // between reading fencing_token and committing COMPLETED under READ COMMITTED.
      const rows = await tx.$queryRaw<
        Array<{
          status: JobStatus;
          lease_owner: string | null;
          fencing_token: number;
          cancel_requested: boolean;
        }>
      >`
        SELECT status, lease_owner, fencing_token, cancel_requested
        FROM "jobs"
        WHERE id = ${job.id}::uuid
        FOR UPDATE
      `;
      const current = rows[0];

      if (
        !current ||
        current.status !== JobStatus.RUNNING ||
        current.lease_owner !== this.options.workerId ||
        current.fencing_token !== job.fencing_token
      ) {
        return { kind: 'STALE_LEASE' as const };
      }

      const finalStatus = current.cancel_requested ? JobStatus.CANCELLED : JobStatus.COMPLETED;
      const attemptStatus = current.cancel_requested
        ? AttemptStatus.CANCELLED
        : AttemptStatus.COMPLETED;
      const now = new Date();

      await tx.jobAttempt.update({
        where: { id: attemptId },
        data: {
          status: attemptStatus,
          finishedAt: now,
          durationMs,
          resultSummary,
        },
      });

      await tx.job.update({
        where: { id: job.id },
        data: {
          status: finalStatus,
          leaseOwner: null,
          leaseExpiresAt: null,
          nextRunAt: null,
          resultSummary,
          completedAt: finalStatus === JobStatus.COMPLETED ? now : null,
          cancelledAt: finalStatus === JobStatus.CANCELLED ? now : null,
          lastError: null,
          version: { increment: 1 },
        },
      });

      return { kind: finalStatus };
    });

    if (outcome.kind === 'STALE_LEASE') {
      logger.warn('Discarded stale worker completion write due to lost lease or fencing mismatch', {
        workerId: this.options.workerId,
        jobId: job.id,
        attemptId,
        fencingToken: job.fencing_token,
      });
      return;
    }

    logger.info(
      outcome.kind === JobStatus.CANCELLED
        ? 'Job execution respected cooperative cancellation'
        : 'Job execution completed',
      {
        workerId: this.options.workerId,
        jobId: job.id,
        jobType: job.job_type,
        attemptId,
        attemptNumber: job.attempt_count,
        status: outcome.kind,
        durationMs,
        correlationId: job.correlation_id,
      },
    );
  }

  private async finalizeFailure(params: {
    job: ClaimedJobRow;
    attemptId: string;
    durationMs: number;
    attemptStatus: AttemptStatus;
    errorCode: string;
    errorMessage: string;
    retryable: boolean;
  }): Promise<void> {
    const { job, attemptId, durationMs, attemptStatus, errorCode, retryable } = params;
    const errorMessage = params.errorMessage.slice(0, 1000);

    const outcome = await prisma.$transaction(async (tx) => {
      // Lock the job row with FOR UPDATE so recovery sweeper cannot interleave
      // between reading fencing_token and committing failure/retry under READ COMMITTED.
      const rows = await tx.$queryRaw<
        Array<{
          status: JobStatus;
          lease_owner: string | null;
          fencing_token: number;
          cancel_requested: boolean;
        }>
      >`
        SELECT status, lease_owner, fencing_token, cancel_requested
        FROM "jobs"
        WHERE id = ${job.id}::uuid
        FOR UPDATE
      `;
      const current = rows[0];

      if (
        !current ||
        current.status !== JobStatus.RUNNING ||
        current.lease_owner !== this.options.workerId ||
        current.fencing_token !== job.fencing_token
      ) {
        return { kind: 'STALE_LEASE' as const };
      }

      const now = new Date();
      let newStatus: JobStatus;
      let nextRunAt: Date | null = null;
      let cancelledAt: Date | null = null;

      if (current.cancel_requested) {
        newStatus = JobStatus.CANCELLED;
        cancelledAt = now;
      } else if (retryable && job.attempt_count < job.max_attempts) {
        // Basic retry scheduling via PostgreSQL (Day 5 adds jitter & DEAD_LETTERED/DLQ routing).
        newStatus = JobStatus.SCHEDULED;
        const delayMs = computeRetryDelayMs(
          job.attempt_count,
          this.options.retryBaseDelayMs,
          this.options.retryMaxDelayMs,
        );
        nextRunAt = new Date(Date.now() + delayMs);
      } else {
        newStatus = JobStatus.FAILED;
      }

      await tx.jobAttempt.update({
        where: { id: attemptId },
        data: {
          status: current.cancel_requested ? AttemptStatus.CANCELLED : attemptStatus,
          finishedAt: now,
          durationMs,
          errorCode,
          errorMessage,
        },
      });

      await tx.job.update({
        where: { id: job.id },
        data: {
          status: newStatus,
          leaseOwner: null,
          leaseExpiresAt: null,
          nextRunAt,
          cancelledAt,
          lastError: `${errorCode}: ${errorMessage}`,
          version: { increment: 1 },
        },
      });

      return { kind: newStatus, nextRunAt };
    });

    if (outcome.kind === 'STALE_LEASE') {
      logger.warn('Discarded stale worker failure write due to lost lease or fencing mismatch', {
        workerId: this.options.workerId,
        jobId: job.id,
        attemptId,
        fencingToken: job.fencing_token,
      });
      return;
    }

    logger.error('Job execution failed', {
      workerId: this.options.workerId,
      jobId: job.id,
      jobType: job.job_type,
      attemptId,
      attemptNumber: job.attempt_count,
      errorCode,
      errorMessage,
      retryable,
      newStatus: outcome.kind,
      nextRunAt: outcome.nextRunAt?.toISOString() ?? null,
      durationMs,
      correlationId: job.correlation_id,
    });
  }
}
