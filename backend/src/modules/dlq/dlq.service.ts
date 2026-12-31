import { JobStatus, Prisma, UserRole } from '@prisma/client';
import { jobStatusCache } from '../../cache/job-status-cache';
import { kafkaEnv } from '../../config/kafka-env';
import { prisma } from '../../db/prisma';
import { AuthenticatedUser } from '../../middleware/auth.middleware';
import { metrics } from '../../observability/metrics';
import { enqueueJobStatusOutboxEvent } from '../../outbox/outbox-events';
import { emitJobUpdatedEvent } from '../../realtime/socket.server';
import { AppError } from '../../utils/app-error';
import { ListDlqQuery, ReplayJobInput } from './dlq.schemas';

export class DlqService {
  async listDeadLettered(actor: AuthenticatedUser, query: ListDlqQuery) {
    const where: Prisma.DlqEntryWhereInput = {
      ...(query.includeReplayed ? {} : { replayedAt: null }),
      ...(actor.role === UserRole.ADMIN ? {} : { job: { userId: actor.id } }),
    };

    const skip = (query.page - 1) * query.limit;

    const [items, total] = await prisma.$transaction([
      prisma.dlqEntry.findMany({
        where,
        orderBy: { quarantinedAt: 'desc' },
        skip,
        take: query.limit,
        include: {
          job: {
            select: {
              id: true,
              userId: true,
              jobType: true,
              status: true,
              attemptCount: true,
              maxAttempts: true,
              correlationId: true,
              lastError: true,
              scheduledAt: true,
              updatedAt: true,
            },
          },
        },
      }),
      prisma.dlqEntry.count({ where }),
    ]);

    return {
      data: items,
      pagination: {
        page: query.page,
        limit: query.limit,
        total,
        totalPages: total === 0 ? 0 : Math.ceil(total / query.limit),
      },
    };
  }

  /**
   * Atomically replays a DEAD_LETTERED job back to SCHEDULED while preserving
   * all prior job_attempts history (extends maxAttempts rather than deleting rows).
   *
   * Safety guarantees:
   * - Row-level lock (`FOR UPDATE`) prevents duplicate concurrent replays.
   * - Ownership check prevents IDOR across users.
   * - Optional replayIdempotencyKey makes retried HTTP requests idempotent.
   */
  async replayDeadLetteredJob(
    actor: AuthenticatedUser,
    jobId: string,
    input: ReplayJobInput,
    options: { headerIdempotencyKey?: string; jobStatusTopic?: string } = {},
  ) {
    const replayKey = options.headerIdempotencyKey ?? input.idempotencyKey;
    const statusTopic = options.jobStatusTopic ?? kafkaEnv.KAFKA_JOB_STATUS_TOPIC;

    const outcome = await prisma.$transaction(async (tx) => {
      const lockedRows = await tx.$queryRaw<
        Array<{
          id: string;
          user_id: string;
          job_type: string;
          status: JobStatus;
          attempt_count: number;
          max_attempts: number;
          correlation_id: string;
        }>
      >`
        SELECT id, user_id, job_type, status, attempt_count, max_attempts, correlation_id
        FROM "jobs"
        WHERE id = ${jobId}::uuid
        FOR UPDATE
      `;

      const job = lockedRows[0];
      if (!job) {
        throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
      }

      if (actor.role !== UserRole.ADMIN && job.user_id !== actor.id) {
        throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
      }

      if (replayKey) {
        const existingReplay = await tx.dlqEntry.findFirst({
          where: {
            jobId,
            replayIdempotencyKey: replayKey,
          },
        });
        if (existingReplay) {
          const currentJob = await tx.job.findUniqueOrThrow({ where: { id: jobId } });
          return {
            job: currentJob,
            dlqEntry: existingReplay,
            idempotentReplay: true,
          };
        }
      }

      if (job.status !== JobStatus.DEAD_LETTERED) {
        throw AppError.conflict(
          `Only DEAD_LETTERED jobs can be replayed (current status: ${job.status})`,
          'JOB_NOT_DEAD_LETTERED',
        );
      }

      const latestDlq = await tx.dlqEntry.findFirst({
        where: { jobId },
        orderBy: { quarantinedAt: 'desc' },
      });

      const now = new Date();
      // Preserve execution attempt history strictly — extend retry budget instead of resetting attemptCount.
      const nextMaxAttempts = Math.min(100, Math.max(job.max_attempts, job.attempt_count) + input.additionalAttempts);

      const updatedJob = await tx.job.update({
        where: { id: jobId },
        data: {
          status: JobStatus.SCHEDULED,
          nextRunAt: now,
          maxAttempts: nextMaxAttempts,
          leaseOwner: null,
          leaseExpiresAt: null,
          cancelRequested: false,
          completedAt: null,
          cancelledAt: null,
          version: { increment: 1 },
        },
      });

      const updatedDlq = latestDlq
        ? await tx.dlqEntry.update({
            where: { id: latestDlq.id },
            data: {
              replayedAt: now,
              replayedByUserId: actor.id,
              replayIdempotencyKey: replayKey ?? latestDlq.replayIdempotencyKey,
              replayCount: { increment: 1 },
            },
          })
        : null;

      await enqueueJobStatusOutboxEvent(tx, {
        topic: statusTopic,
        jobId: updatedJob.id,
        userId: updatedJob.userId,
        jobType: updatedJob.jobType,
        status: updatedJob.status,
        attemptCount: updatedJob.attemptCount,
        maxAttempts: updatedJob.maxAttempts,
        correlationId: updatedJob.correlationId,
        occurredAt: now,
      });

      return {
        job: updatedJob,
        dlqEntry: updatedDlq,
        idempotentReplay: false,
      };
    });

    await jobStatusCache.invalidate(jobId);

    if (!outcome.idempotentReplay) {
      metrics.incrementCounter('dlq_replays_total', 'Manual DLQ job replays executed');
      emitJobUpdatedEvent({
        jobId: outcome.job.id,
        userId: outcome.job.userId,
        jobType: outcome.job.jobType,
        status: outcome.job.status,
        attemptCount: outcome.job.attemptCount,
        maxAttempts: outcome.job.maxAttempts,
        correlationId: outcome.job.correlationId,
        timestamp: outcome.job.updatedAt.toISOString(),
      });
    }

    return outcome;
  }
}

export const dlqService = new DlqService();
