import crypto from 'crypto';
import { AttemptStatus, JobStatus, Prisma } from '@prisma/client';
import { jobStatusCache } from '../cache/job-status-cache';
import { kafkaEnv } from '../config/kafka-env';
import { prisma } from '../db/prisma';
import { parseJobReadyEvent } from '../messaging/events';
import { ConsumedMessageContext } from '../messaging/kafka.consumer';
import { metrics } from '../observability/metrics';
import { enqueueDlqOutboxEvent, enqueueJobStatusOutboxEvent } from '../outbox/outbox-events';
import { logger } from '../utils/logger';
import { computeRetryDelayMs } from '../utils/retry';
import {
  createDefaultHandlerRegistry,
  JobHandlerError,
  JobHandlerRegistry,
} from './handler.registry';
import { LeaseHeartbeatManager } from './lease-heartbeat';

interface ClaimedJobRow {
  id: string;
  user_id: string;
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
        timer = setTimeout(
          () => reject(new ExecutionTimeoutError(timeoutSeconds)),
          timeoutSeconds * 1000,
        );
        timer.unref();
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

export interface WorkerExecutionOptions {
  workerId: string;
  leaseMs: number;
  heartbeatIntervalMs?: number;
  retryBaseDelayMs: number;
  retryMaxDelayMs: number;
  retryJitterRatio?: number;
  jobStatusTopic?: string;
  jobDlqTopic?: string;
}

export class WorkerExecutionService {
  private readonly heartbeatIntervalMs: number;
  private readonly retryJitterRatio: number;
  private readonly jobStatusTopic: string;
  private readonly jobDlqTopic: string;
  private readonly activeHeartbeats = new Set<LeaseHeartbeatManager>();

  constructor(
    private readonly options: WorkerExecutionOptions,
    private readonly registry: JobHandlerRegistry = createDefaultHandlerRegistry(),
  ) {
    this.heartbeatIntervalMs =
      options.heartbeatIntervalMs ??
      Math.max(1000, Math.min(15000, Math.floor(options.leaseMs / 3)));
    this.retryJitterRatio = options.retryJitterRatio ?? 0.25;
    this.jobStatusTopic = options.jobStatusTopic ?? kafkaEnv.KAFKA_JOB_STATUS_TOPIC;
    this.jobDlqTopic = options.jobDlqTopic ?? kafkaEnv.KAFKA_JOB_DLQ_TOPIC;
  }

  /**
   * Stops any active heartbeat timers during graceful shutdown.
   */
  stopAllHeartbeats(): void {
    for (const hb of this.activeHeartbeats) {
      hb.stop();
    }
    this.activeHeartbeats.clear();
  }

  /**
   * Authoritative PostgreSQL lease renewal guarded by jobId, RUNNING status,
   * lease_owner, and fencing_token.
   */
  async renewLease(params: {
    jobId: string;
    workerId: string;
    fencingToken: number;
    newExpiresAt: Date;
  }): Promise<boolean> {
    const updatedCount = await prisma.$executeRaw`
      UPDATE "jobs"
      SET lease_expires_at = ${params.newExpiresAt},
          updated_at = NOW()
      WHERE id = ${params.jobId}::uuid
        AND status = 'RUNNING'::"job_status"
        AND lease_owner = ${params.workerId}
        AND fencing_token = ${params.fencingToken}
    `;
    return updatedCount === 1;
  }

  /**
   * Atomically claims an eligible QUEUED job in PostgreSQL, records a RUNNING
   * JobAttempt, and enqueues a JOB_STATUS_CHANGED outbox event in the same transaction.
   */
  async claimJobForExecution(jobId: string): Promise<ClaimExecutionResult> {
    const leaseExpiresAt = new Date(Date.now() + this.options.leaseMs);

    const result = await prisma.$transaction(async (tx): Promise<ClaimExecutionResult> => {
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
        RETURNING id, user_id, job_type, payload, correlation_id, attempt_count, max_attempts, timeout_seconds, fencing_token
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

      await enqueueJobStatusOutboxEvent(tx, {
        topic: this.jobStatusTopic,
        jobId: claimed.id,
        userId: claimed.user_id,
        jobType: claimed.job_type,
        status: JobStatus.RUNNING,
        attemptCount: claimed.attempt_count,
        maxAttempts: claimed.max_attempts,
        correlationId: claimed.correlation_id,
      });

      return {
        status: 'CLAIMED',
        job: claimed,
        attemptId: attempt.id,
      };
    });

    if (result.status === 'CLAIMED') {
      await jobStatusCache.invalidate(result.job.id);
    }

    return result;
  }

  /**
   * Processes a single Kafka JOB_READY message using manual offset commits.
   */
  async handleKafkaMessage(ctx: ConsumedMessageContext): Promise<void> {
    const parsed = parseJobReadyEvent(ctx.value);
    if (!parsed.success) {
      metrics.incrementCounter('worker_invalid_messages_total', 'Malformed Kafka job events skipped');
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

    // Throws BEFORE commitOffset() if PostgreSQL is unavailable.
    const claim = await this.claimJobForExecution(event.jobId);

    if (claim.status === 'SKIPPED') {
      metrics.incrementCounter('worker_skipped_events_total', 'Duplicate or ineligible events skipped', {
        reason: claim.reason,
      });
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

    // Durable RUNNING claim + JobAttempt row committed in PostgreSQL.
    await ctx.commitOffset();

    await this.executeClaimedJob(claim.job, claim.attemptId, event.eventId);
  }

  private async executeClaimedJob(
    job: ClaimedJobRow,
    attemptId: string,
    eventId: string,
  ): Promise<void> {
    const startedAtMs = Date.now();
    metrics.incrementCounter('jobs_executed_total', 'Job executions started', {
      jobType: job.job_type,
    });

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

    const heartbeat = new LeaseHeartbeatManager({
      jobId: job.id,
      workerId: this.options.workerId,
      fencingToken: job.fencing_token,
      leaseMs: this.options.leaseMs,
      heartbeatIntervalMs: this.heartbeatIntervalMs,
      renewLeaseFn: (params) => this.renewLease(params),
      onPresenceFn: () =>
        jobStatusCache.recordWorkerHeartbeat(
          this.options.workerId,
          job.id,
          Math.ceil(this.options.leaseMs / 1000),
        ),
    });

    this.activeHeartbeats.add(heartbeat);
    heartbeat.start();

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
    } finally {
      heartbeat.stop();
      this.activeHeartbeats.delete(heartbeat);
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

      await enqueueJobStatusOutboxEvent(tx, {
        topic: this.jobStatusTopic,
        jobId: job.id,
        userId: job.user_id,
        jobType: job.job_type,
        status: finalStatus,
        attemptCount: job.attempt_count,
        maxAttempts: job.max_attempts,
        correlationId: job.correlation_id,
        occurredAt: now,
      });

      return { kind: finalStatus };
    });

    if (outcome.kind === 'STALE_LEASE') {
      metrics.incrementCounter('worker_stale_writes_total', 'Stale worker finalizations rejected');
      logger.warn('Discarded stale worker completion write due to lost lease or fencing mismatch', {
        workerId: this.options.workerId,
        jobId: job.id,
        attemptId,
        fencingToken: job.fencing_token,
      });
      return;
    }

    await jobStatusCache.invalidate(job.id);
    if (outcome.kind === JobStatus.COMPLETED) {
      metrics.incrementCounter('jobs_completed_total', 'Jobs completed successfully', {
        jobType: job.job_type,
      });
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
      let dlqEntryId: string | undefined;

      if (current.cancel_requested) {
        newStatus = JobStatus.CANCELLED;
        cancelledAt = now;
      } else if (retryable && job.attempt_count < job.max_attempts) {
        // Retry with bounded exponential backoff + jitter persisted in PostgreSQL.
        newStatus = JobStatus.SCHEDULED;
        const delayMs = computeRetryDelayMs(
          job.attempt_count,
          this.options.retryBaseDelayMs,
          this.options.retryMaxDelayMs,
          { jitterRatio: this.retryJitterRatio },
        );
        nextRunAt = new Date(Date.now() + delayMs);
      } else {
        // Non-retryable or exhausted attempts -> atomically record DEAD_LETTERED
        // alongside durable dlq_entries row + job.dlq outbox event.
        newStatus = JobStatus.DEAD_LETTERED;
        dlqEntryId = crypto.randomUUID();

        await tx.dlqEntry.create({
          data: {
            id: dlqEntryId,
            jobId: job.id,
            attemptNumber: job.attempt_count,
            workerId: this.options.workerId,
            errorCode,
            errorMessage,
            correlationId: job.correlation_id,
            snapshot: {
              jobType: job.job_type,
              attemptCount: job.attempt_count,
              maxAttempts: job.max_attempts,
              retryable,
              attemptStatus,
              durationMs,
            },
            quarantinedAt: now,
          },
        });

        await enqueueDlqOutboxEvent(tx, {
          topic: this.jobDlqTopic,
          dlqEntryId,
          jobId: job.id,
          userId: job.user_id,
          jobType: job.job_type,
          attemptNumber: job.attempt_count,
          workerId: this.options.workerId,
          errorCode,
          errorMessage,
          correlationId: job.correlation_id,
          quarantinedAt: now,
        });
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

      await enqueueJobStatusOutboxEvent(tx, {
        topic: this.jobStatusTopic,
        jobId: job.id,
        userId: job.user_id,
        jobType: job.job_type,
        status: newStatus,
        attemptCount: job.attempt_count,
        maxAttempts: job.max_attempts,
        correlationId: job.correlation_id,
        occurredAt: now,
      });

      return { kind: newStatus, nextRunAt, dlqEntryId };
    });

    if (outcome.kind === 'STALE_LEASE') {
      metrics.incrementCounter('worker_stale_writes_total', 'Stale worker finalizations rejected');
      logger.warn('Discarded stale worker failure write due to lost lease or fencing mismatch', {
        workerId: this.options.workerId,
        jobId: job.id,
        attemptId,
        fencingToken: job.fencing_token,
      });
      return;
    }

    await jobStatusCache.invalidate(job.id);
    if (outcome.kind === JobStatus.SCHEDULED) {
      metrics.incrementCounter('jobs_retried_total', 'Jobs scheduled for retry', {
        jobType: job.job_type,
        errorCode,
      });
    } else if (outcome.kind === JobStatus.DEAD_LETTERED) {
      metrics.incrementCounter('jobs_dead_lettered_total', 'Jobs routed to Dead Letter Queue', {
        jobType: job.job_type,
        errorCode,
      });
    }

    logger.error(
      outcome.kind === JobStatus.DEAD_LETTERED
        ? 'Job execution failed permanently and routed to DLQ via outbox'
        : 'Job execution failed; scheduled retry',
      {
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
        dlqEntryId: outcome.dlqEntryId ?? null,
        durationMs,
        correlationId: job.correlation_id,
      },
    );
  }
}
