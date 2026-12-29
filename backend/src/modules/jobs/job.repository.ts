import { JobStatus, Prisma, ScheduleType } from '@prisma/client';
import { prisma } from '../../db/prisma';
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
    return prisma.job.create({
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
  }

  async findByIdWithAttempts(id: string) {
    return prisma.job.findUnique({
      where: { id },
      include: {
        attempts: {
          orderBy: { attemptNumber: 'asc' },
        },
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
   * Prevents race conditions between user cancellation and Day 4 scheduler/worker claims.
   */
  async cancelConditionally(id: string) {
    return prisma.$transaction(async (tx) => {
      const result = await tx.job.updateMany({
        where: {
          id,
          status: { in: [...DIRECTLY_CANCELLABLE_STATUSES] },
        },
        data: {
          status: JobStatus.CANCELLED,
          cancelRequested: true,
          cancelledAt: new Date(),
          nextRunAt: null,
          version: { increment: 1 },
        },
      });

      if (result.count === 0) {
        return null;
      }

      return tx.job.findUnique({ where: { id } });
    });
  }

  /**
   * Flags cooperative cancellation when a job is already RUNNING.
   * Day 4 workers must inspect cancelRequested before committing COMPLETED.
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
