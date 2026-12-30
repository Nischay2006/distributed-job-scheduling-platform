import crypto from 'crypto';
import { JobStatus } from '@prisma/client';
import { prisma } from '../db/prisma';
import { JOB_READY_EVENT_TYPE } from '../messaging/events';
import { logger } from '../utils/logger';

interface ClaimedDueJobRow {
  id: string;
  job_type: string;
  correlation_id: string;
  scheduled_at: Date;
}

export interface ClaimedDueJobResult {
  jobId: string;
  outboxEventId: string;
  jobType: string;
  correlationId: string;
}

export interface StaleRecoveryResult {
  jobId: string;
  newStatus: JobStatus;
  attemptNumber: number;
  previousLeaseOwner: string | null;
  newFencingToken: number;
}

/**
 * Computes bounded exponential backoff delay (ms) without jitter (Day 5 adds jitter & policies).
 */
export function computeRetryDelayMs(
  attemptCount: number,
  baseDelayMs: number,
  maxDelayMs: number,
): number {
  const exponent = Math.max(0, attemptCount - 1);
  return Math.min(maxDelayMs, baseDelayMs * Math.pow(2, exponent));
}

export class SchedulerService {
  constructor(
    private readonly schedulerId: string,
    private readonly jobReadyTopic: string,
    private readonly batchSize: number,
  ) {}

  /**
   * Atomically claims due SCHEDULED jobs and writes JOB_READY outbox events
   * in the same PostgreSQL transaction using SELECT ... FOR UPDATE SKIP LOCKED.
   * Safe for multiple concurrent scheduler instances.
   */
  async claimDueJobsAndEnqueueOutbox(): Promise<ClaimedDueJobResult[]> {
    const claimed = await prisma.$transaction(async (tx) => {
      const dueJobs = await tx.$queryRaw<ClaimedDueJobRow[]>`
        SELECT id, job_type, correlation_id, scheduled_at
        FROM "jobs"
        WHERE status = 'SCHEDULED'::"job_status"
          AND next_run_at IS NOT NULL
          AND next_run_at <= NOW()
          AND cancel_requested = false
        ORDER BY priority DESC, next_run_at ASC, created_at ASC
        LIMIT ${this.batchSize}
        FOR UPDATE SKIP LOCKED
      `;

      if (dueJobs.length === 0) {
        return [];
      }

      const results: ClaimedDueJobResult[] = [];
      const now = new Date();

      for (const job of dueJobs) {
        const outboxEventId = crypto.randomUUID();
        const eventPayload = {
          eventId: outboxEventId,
          eventType: JOB_READY_EVENT_TYPE,
          jobId: job.id,
          jobType: job.job_type,
          correlationId: job.correlation_id,
          scheduledAt: job.scheduled_at.toISOString(),
          occurredAt: now.toISOString(),
          version: 1,
        };

        await tx.$executeRaw`
          UPDATE "jobs"
          SET status = 'QUEUED'::"job_status",
              version = version + 1,
              updated_at = NOW()
          WHERE id = ${job.id}::uuid
            AND status = 'SCHEDULED'::"job_status"
        `;

        await tx.outboxEvent.create({
          data: {
            id: outboxEventId,
            eventType: JOB_READY_EVENT_TYPE,
            aggregateType: 'JOB',
            aggregateId: job.id,
            topic: this.jobReadyTopic,
            partitionKey: job.id,
            payload: eventPayload,
            correlationId: job.correlation_id,
          },
        });

        results.push({
          jobId: job.id,
          outboxEventId,
          jobType: job.job_type,
          correlationId: job.correlation_id,
        });
      }

      return results;
    });

    if (claimed.length > 0) {
      for (const item of claimed) {
        logger.info('Scheduler claimed due job and created outbox event', {
          schedulerId: this.schedulerId,
          jobId: item.jobId,
          jobType: item.jobType,
          eventId: item.outboxEventId,
          correlationId: item.correlationId,
        });
      }
    } else {
      logger.debug('Scheduler poll found no due jobs', {
        schedulerId: this.schedulerId,
      });
    }

    return claimed;
  }

  /**
   * Basic stale-execution recovery foundation (Day 5 adds active heartbeats & DLQ).
   * Detects jobs stuck in RUNNING past lease_expires_at, closes their stale attempt
   * as TIMED_OUT, increments fencing_token to block waking zombie workers, and
   * reschedules (if attempts remain) or marks FAILED (if exhausted).
   */
  async recoverExpiredLeases(
    batchSize: number,
    retryBaseDelayMs: number,
    retryMaxDelayMs: number,
  ): Promise<StaleRecoveryResult[]> {
    interface ExpiredJobRow {
      id: string;
      attempt_count: number;
      max_attempts: number;
      lease_owner: string | null;
      fencing_token: number;
      correlation_id: string;
      cancel_requested: boolean;
    }

    const recovered = await prisma.$transaction(async (tx) => {
      const expired = await tx.$queryRaw<ExpiredJobRow[]>`
        SELECT id, attempt_count, max_attempts, lease_owner, fencing_token, correlation_id, cancel_requested
        FROM "jobs"
        WHERE status = 'RUNNING'::"job_status"
          AND lease_expires_at IS NOT NULL
          AND lease_expires_at <= NOW()
        ORDER BY lease_expires_at ASC
        LIMIT ${batchSize}
        FOR UPDATE SKIP LOCKED
      `;

      const results: StaleRecoveryResult[] = [];

      for (const job of expired) {
        const nextFencingToken = job.fencing_token + 1;
        const attemptNumber = job.attempt_count;

        await tx.$executeRaw`
          UPDATE "job_attempts"
          SET status = 'TIMED_OUT'::"attempt_status",
              finished_at = NOW(),
              duration_ms = GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - started_at)) * 1000))::int,
              error_code = 'LEASE_EXPIRED',
              error_message = 'Execution lease expired before worker finalized outcome'
          WHERE job_id = ${job.id}::uuid
            AND attempt_number = ${attemptNumber}
            AND status = 'RUNNING'::"attempt_status"
        `;

        let newStatus: JobStatus;
        let nextRunAt: Date | null = null;
        let cancelledAt: Date | null = null;

        if (job.cancel_requested) {
          newStatus = JobStatus.CANCELLED;
          cancelledAt = new Date();
        } else if (job.attempt_count < job.max_attempts) {
          // Follow valid state machine path: RUNNING -> RETRYING -> SCHEDULED (atomic inside tx).
          newStatus = JobStatus.SCHEDULED;
          const delayMs = computeRetryDelayMs(job.attempt_count, retryBaseDelayMs, retryMaxDelayMs);
          nextRunAt = new Date(Date.now() + delayMs);
        } else {
          newStatus = JobStatus.FAILED;
        }

        await tx.$executeRaw`
          UPDATE "jobs"
          SET status = ${newStatus}::"job_status",
              lease_owner = NULL,
              lease_expires_at = NULL,
              fencing_token = ${nextFencingToken},
              next_run_at = ${nextRunAt},
              cancelled_at = ${cancelledAt},
              last_error = 'LEASE_EXPIRED: Worker lease expired before completion',
              version = version + 1,
              updated_at = NOW()
          WHERE id = ${job.id}::uuid
            AND status = 'RUNNING'::"job_status"
            AND fencing_token = ${job.fencing_token}
        `;

        results.push({
          jobId: job.id,
          newStatus,
          attemptNumber,
          previousLeaseOwner: job.lease_owner,
          newFencingToken: nextFencingToken,
        });
      }

      return results;
    });

    for (const item of recovered) {
      logger.warn('Recovered job with expired execution lease', {
        schedulerId: this.schedulerId,
        jobId: item.jobId,
        attemptNumber: item.attemptNumber,
        previousWorkerId: item.previousLeaseOwner,
        newStatus: item.newStatus,
        newFencingToken: item.newFencingToken,
      });
    }

    return recovered;
  }
}
