import { JobStatus, Prisma, ScheduleType, UserRole } from '@prisma/client';
import { AuthenticatedUser } from '../../middleware/auth.middleware';
import { AppError } from '../../utils/app-error';
import { jobRepository, JobRepository } from './job.repository';
import { CreateJobInput, ListJobsQuery } from './job.schemas';
import { isDirectlyCancellable } from './job.state-machine';

export class JobService {
  constructor(private readonly repo: JobRepository = jobRepository) {}

  private assertOwnership(jobUserId: string, actor: AuthenticatedUser): void {
    if (actor.role !== UserRole.ADMIN && jobUserId !== actor.id) {
      // Return 404 rather than 403 to avoid disclosing job existence across users.
      throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
    }
  }

  async createJob(
    actor: AuthenticatedUser,
    input: CreateJobInput,
    options: { correlationId: string; headerIdempotencyKey?: string },
  ) {
    const idempotencyKey = options.headerIdempotencyKey ?? input.idempotencyKey;

    if (idempotencyKey) {
      const existing = await this.repo.findByUserAndIdempotencyKey(actor.id, idempotencyKey);
      if (existing) {
        return { job: existing, idempotentReplay: true };
      }
    }

    const scheduledAt =
      input.scheduleType === ScheduleType.DELAYED && input.scheduledAt
        ? new Date(input.scheduledAt)
        : new Date();

    try {
      const job = await this.repo.create({
        userId: actor.id,
        jobType: input.jobType,
        payload: input.payload as Prisma.InputJsonValue,
        scheduleType: input.scheduleType,
        priority: input.priority,
        maxAttempts: input.maxAttempts,
        timeoutSeconds: input.timeoutSeconds,
        idempotencyKey,
        correlationId: options.correlationId,
        scheduledAt,
        nextRunAt: scheduledAt,
      });

      return { job, idempotentReplay: false };
    } catch (err) {
      // Handle race where two identical idempotent requests arrive concurrently.
      if (
        idempotencyKey &&
        err instanceof Prisma.PrismaClientKnownRequestError &&
        err.code === 'P2002'
      ) {
        const existing = await this.repo.findByUserAndIdempotencyKey(actor.id, idempotencyKey);
        if (existing) {
          return { job: existing, idempotentReplay: true };
        }
      }
      throw err;
    }
  }

  async getJobById(actor: AuthenticatedUser, id: string) {
    const job = await this.repo.findByIdWithAttempts(id);
    if (!job) {
      throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
    }
    this.assertOwnership(job.userId, actor);
    return job;
  }

  async listJobs(actor: AuthenticatedUser, query: ListJobsQuery) {
    const userIdFilter = actor.role === UserRole.ADMIN ? undefined : actor.id;
    const { items, total } = await this.repo.list({
      userId: userIdFilter,
      status: query.status,
      jobType: query.jobType,
      page: query.page,
      limit: query.limit,
    });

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

  async cancelJob(actor: AuthenticatedUser, id: string) {
    const existing = await this.repo.findById(id);
    if (!existing) {
      throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
    }
    this.assertOwnership(existing.userId, actor);

    if (isDirectlyCancellable(existing.status)) {
      const cancelled = await this.repo.cancelConditionally(id);
      if (cancelled) {
        return { job: cancelled, cooperativeCancellation: false };
      }

      // Re-fetch to distinguish concurrent transition to RUNNING vs terminal state.
      const latest = await this.repo.findById(id);
      if (!latest) {
        throw AppError.notFound('Job not found', 'JOB_NOT_FOUND');
      }
      if (latest.status === JobStatus.RUNNING) {
        const flagged = await this.repo.requestCooperativeCancellation(id);
        if (flagged) {
          return { job: flagged, cooperativeCancellation: true };
        }
      }
      throw AppError.conflict(
        `Job cannot be cancelled from status ${latest.status}`,
        'INVALID_STATE_TRANSITION',
      );
    }

    if (existing.status === JobStatus.RUNNING) {
      const flagged = await this.repo.requestCooperativeCancellation(id);
      if (!flagged) {
        throw AppError.conflict(
          'Job changed state before cancellation could be requested',
          'INVALID_STATE_TRANSITION',
        );
      }
      return { job: flagged, cooperativeCancellation: true };
    }

    throw AppError.conflict(
      `Job cannot be cancelled from status ${existing.status}`,
      'INVALID_STATE_TRANSITION',
    );
  }
}

export const jobService = new JobService();
