import crypto from 'crypto';
import { JobStatus } from '@prisma/client';
import { jobStatusCache } from '../cache/job-status-cache';
import { kafkaEnv } from '../config/kafka-env';
import { prisma } from '../db/prisma';
import { JOB_READY_EVENT_TYPE } from '../messaging/events';
import { metrics } from '../observability/metrics';
import { enqueueDlqOutboxEvent, enqueueJobStatusOutboxEvent } from '../outbox/outbox-events';
import { logger } from '../utils/logger';
import { computeRetryDelayMs } from '../utils/retry';

export { computeRetryDelayMs };

interface ClaimedDueJobRow {
  id: string;
  user_id: string;
  job_type: string;
  correlation_id: string;
  scheduled_at: Date;
  attempt_count: number;
  max_attempts: number;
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
  dlqEntryId?: string;
}

export interface SchedulerTopics {
  jobReadyTopic: string;
  jobStatusTopic: string;
  jobDlqTopic: string;
}

export class SchedulerService {
  private readonly topics: SchedulerTopics;

  constructor(
    private readonly schedulerId: string,
    jobReadyTopic: string,
    private readonly batchSize: number,
    extraTopics?: Partial<Pick<SchedulerTopics, 'jobStatusTopic' | 'jobDlqTopic'>>,
  ) {
    this.topics = {
      jobReadyTopic,
      jobStatusTopic: extraTopics?.jobStatusTopic ?? kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
      jobDlqTopic: extraTopics?.jobDlqTopic ?? kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
    };
  }

  /**
   * Atomically claims due SCHEDULED jobs and writes JOB_READY + JOB_STATUS_CHANGED
   * outbox events in the same PostgreSQL transaction using SELECT ... FOR UPDATE SKIP LOCKED.
   * Safe for multiple concurrent scheduler instances.
   */
  async claimDueJobsAndEnqueueOutbox(): Promise<ClaimedDueJobResult[]> {
    const claimed = await prisma.$transaction(async (tx) => {
      const dueJobs = await tx.$queryRaw<ClaimedDueJobRow[]>`
        SELECT id, user_id, job_type, correlation_id, scheduled_at, attempt_count, max_attempts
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
            topic: this.topics.jobReadyTopic,
            partitionKey: job.id,
            payload: eventPayload,
            correlationId: job.correlation_id,
          },
        });

        await enqueueJobStatusOutboxEvent(tx, {
          topic: this.topics.jobStatusTopic,
          jobId: job.id,
          userId: job.user_id,
          jobType: job.job_type,
          status: JobStatus.QUEUED,
          attemptCount: job.attempt_count,
          maxAttempts: job.max_attempts,
          correlationId: job.correlation_id,
          occurredAt: now,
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
      metrics.incrementCounter(
        'scheduler_jobs_claimed_total',
        'Due jobs claimed by scheduler and enqueued to outbox',
        { schedulerId: this.schedulerId },
        claimed.length,
      );

      for (const item of claimed) {
        await jobStatusCache.invalidate(item.jobId);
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
   * Detects jobs stuck in RUNNING past lease_expires_at, closes their stale attempt
   * as TIMED_OUT (with elapsed duration), increments fencing_token to block waking
   * zombie workers, and either reschedules (with exponential backoff + jitter) or
   * atomically dead-letters (creating dlq_entries + job.dlq outbox event).
   */
  async recoverExpiredLeases(
    batchSize: number,
    retryBaseDelayMs: number,
    retryMaxDelayMs: number,
    jitterRatio = 0,
    randomFn?: () => number,
  ): Promise<StaleRecoveryResult[]> {
    interface ExpiredJobRow {
      id: string;
      user_id: string;
      job_type: string;
      attempt_count: number;
      max_attempts: number;
      lease_owner: string | null;
      fencing_token: number;
      correlation_id: string;
      cancel_requested: boolean;
    }

    const recovered = await prisma.$transaction(async (tx) => {
      const expired = await tx.$queryRaw<ExpiredJobRow[]>`
        SELECT id, user_id, job_type, attempt_count, max_attempts, lease_owner, fencing_token, correlation_id, cancel_requested
        FROM "jobs"
        WHERE status = 'RUNNING'::"job_status"
          AND lease_expires_at IS NOT NULL
          AND lease_expires_at <= NOW()
        ORDER BY lease_expires_at ASC
        LIMIT ${batchSize}
        FOR UPDATE SKIP LOCKED
      `;

      const results: StaleRecoveryResult[] = [];
      const now = new Date();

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
        let dlqEntryId: string | undefined;

        if (job.cancel_requested) {
          newStatus = JobStatus.CANCELLED;
          cancelledAt = now;
        } else if (job.attempt_count < job.max_attempts) {
          newStatus = JobStatus.SCHEDULED;
          const delayMs = computeRetryDelayMs(job.attempt_count, retryBaseDelayMs, retryMaxDelayMs, {
            jitterRatio,
            randomFn,
          });
          nextRunAt = new Date(Date.now() + delayMs);
        } else {
          // Retries exhausted -> dead-letter atomically with DLQ record + outbox event.
          newStatus = JobStatus.DEAD_LETTERED;
          dlqEntryId = crypto.randomUUID();
          await tx.dlqEntry.create({
            data: {
              id: dlqEntryId,
              jobId: job.id,
              attemptNumber,
              workerId: job.lease_owner,
              errorCode: 'LEASE_EXPIRED',
              errorMessage: 'Execution lease expired and max attempts were exhausted',
              correlationId: job.correlation_id,
              snapshot: {
                jobType: job.job_type,
                attemptCount: job.attempt_count,
                maxAttempts: job.max_attempts,
                previousLeaseOwner: job.lease_owner,
                reason: 'LEASE_EXPIRED_EXHAUSTED',
              },
              quarantinedAt: now,
            },
          });

          await enqueueDlqOutboxEvent(tx, {
            topic: this.topics.jobDlqTopic,
            dlqEntryId,
            jobId: job.id,
            userId: job.user_id,
            jobType: job.job_type,
            attemptNumber,
            workerId: job.lease_owner,
            errorCode: 'LEASE_EXPIRED',
            errorMessage: 'Execution lease expired and max attempts were exhausted',
            correlationId: job.correlation_id,
            quarantinedAt: now,
          });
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

        await enqueueJobStatusOutboxEvent(tx, {
          topic: this.topics.jobStatusTopic,
          jobId: job.id,
          userId: job.user_id,
          jobType: job.job_type,
          status: newStatus,
          attemptCount: job.attempt_count,
          maxAttempts: job.max_attempts,
          correlationId: job.correlation_id,
          occurredAt: now,
        });

        results.push({
          jobId: job.id,
          newStatus,
          attemptNumber,
          previousLeaseOwner: job.lease_owner,
          newFencingToken: nextFencingToken,
          dlqEntryId,
        });
      }

      return results;
    });

    for (const item of recovered) {
      await jobStatusCache.invalidate(item.jobId);
      metrics.incrementCounter(
        'scheduler_leases_recovered_total',
        'Expired worker execution leases recovered',
        { newStatus: item.newStatus },
      );
      if (item.newStatus === JobStatus.DEAD_LETTERED) {
        metrics.incrementCounter('jobs_dead_lettered_total', 'Jobs routed to Dead Letter Queue', {
          reason: 'LEASE_EXPIRED',
        });
      }
      logger.warn('Recovered job with expired execution lease', {
        schedulerId: this.schedulerId,
        jobId: item.jobId,
        attemptNumber: item.attemptNumber,
        previousWorkerId: item.previousLeaseOwner,
        newStatus: item.newStatus,
        newFencingToken: item.newFencingToken,
        dlqEntryId: item.dlqEntryId,
      });
    }

    return recovered;
  }
}
