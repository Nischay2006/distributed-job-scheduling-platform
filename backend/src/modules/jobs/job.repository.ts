import { JobStatus, Prisma, ScheduleType } from '@prisma/client';
import { kafkaEnv } from '../../config/kafka-env';
import { prisma } from '../../db/prisma';
import { enqueueJobStatusOutboxEvent } from '../../outbox/outbox-events';
import { DIRECTLY_CANCELLABLE_STATUSES } from './job.state-machine';

export interface CreateJobRecordData {
  userId: string;
  jobType: string;
  payload: Prisma.InputJsonValue;
  scheduleType: ScheduleType;
  priority: number;
  maxAttempts: number;
  timeoutSeconds: number;
  idempotencyKey?: string;
  correlationId: string;
  scheduledAt: Date;
  nextRunAt: Date;
}

export class JobRepository {
  async findByUserAndIdempotencyKey(userId: string, idempotencyKey: string) {
    return prisma.job.findUnique({
      where: {
        userId_idempotencyKey: {
          userId,
          idempotencyKey,
        },
      },
    });
  }

  async create(data: CreateJobRecordData) {
    return prisma.$transaction(async (tx) => {
      const job = await tx.job.create({
        data: {
          userId: data.userId,
          jobType: data.jobType,
          payload: data.payload,
          status: JobStatus.SCHEDULED,
          scheduleType: data.scheduleType,
          priority: data.priority,
          maxAttempts: data.maxAttempts,
          timeoutSeconds: data.timeoutSeconds,
          idempotencyKey: data.idempotencyKey ?? null,
          correlationId: data.correlationId,
          scheduledAt: data.scheduledAt,
          nextRunAt: data.nextRunAt,
        },
      });

      await enqueueJobStatusOutboxEvent(tx, {
        topic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
        jobId: job.id,
        userId: job.userId,
        jobType: job.jobType,
        status: job.status,
        attemptCount: job.attemptCount,
        maxAttempts: job.maxAttempts,
        correlationId: job.correlationId,
        occurredAt: job.createdAt,
      });

      return job;
    });
  }

  async findByIdWithAttempts(id: string) {
    return prisma.job.findUnique({
      where: { id },
      include: {
        attempts: {
          orderBy: { attemptNumber: 'asc' },
        },
        dlqEntries: {
          orderBy: { quarantinedAt: 'desc' },
        },
      },
    });
  }

  async findStatusSummaryById(id: string) {
    return prisma.job.findUnique({
      where: { id },
      select: {
        id: true,
        userId: true,
        status: true,
        attemptCount: true,
        maxAttempts: true,
        updatedAt: true,
        correlationId: true,
      },
    });
  }

  async findById(id: string) {
    return prisma.job.findUnique({ where: { id } });
  }

  async list(params: {
    userId?: string;
    status?: JobStatus;
    jobType?: string;
    page: number;
    limit: number;
  }) {
    const where: Prisma.JobWhereInput = {
      ...(params.userId ? { userId: params.userId } : {}),
      ...(params.status ? { status: params.status } : {}),
      ...(params.jobType ? { jobType: params.jobType } : {}),
    };

    const skip = (params.page - 1) * params.limit;

    const [items, total] = await prisma.$transaction([
      prisma.job.findMany({
        where,
        orderBy: { createdAt: 'desc' },
        skip,
        take: params.limit,
      }),
      prisma.job.count({ where }),
    ]);

    return { items, total };
  }

  /**
   * Atomically cancels a job only if its current status is in DIRECTLY_CANCELLABLE_STATUSES.
   * Writes JOB_STATUS_CHANGED outbox event in the same transaction.
   */
  async cancelConditionally(id: string) {
    return prisma.$transaction(async (tx) => {
      const now = new Date();
      const result = await tx.job.updateMany({
        where: {
          id,
          status: { in: [...DIRECTLY_CANCELLABLE_STATUSES] },
        },
        data: {
          status: JobStatus.CANCELLED,
          cancelRequested: true,
          cancelledAt: now,
          nextRunAt: null,
          version: { increment: 1 },
        },
      });

      if (result.count === 0) {
        return null;
      }

      const job = await tx.job.findUniqueOrThrow({ where: { id } });
      await enqueueJobStatusOutboxEvent(tx, {
        topic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
        jobId: job.id,
        userId: job.userId,
        jobType: job.jobType,
        status: job.status,
        attemptCount: job.attemptCount,
        maxAttempts: job.maxAttempts,
        correlationId: job.correlationId,
        occurredAt: now,
      });

      return job;
    });
  }

  /**
   * Flags cooperative cancellation when a job is already RUNNING.
   * Workers inspect cancelRequested before committing COMPLETED.
   */
  async requestCooperativeCancellation(id: string) {
    return prisma.$transaction(async (tx) => {
      const result = await tx.job.updateMany({
        where: {
          id,
          status: JobStatus.RUNNING,
        },
        data: {
          cancelRequested: true,
          version: { increment: 1 },
        },
      });

      if (result.count === 0) {
        return null;
      }

      return tx.job.findUnique({ where: { id } });
    });
  }
}

export const jobRepository = new JobRepository();
