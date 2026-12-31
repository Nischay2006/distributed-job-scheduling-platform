import { Request, Response } from 'express';
import { AppError } from '../../utils/app-error';
import { logger } from '../../utils/logger';
import { ListJobsQuery } from './job.schemas';
import { jobService } from './job.service';

export async function createJob(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }

  const rawHeaderKey = req.header('idempotency-key')?.trim();
  if (rawHeaderKey && rawHeaderKey.length > 128) {
    throw AppError.badRequest(
      'Idempotency-Key header must not exceed 128 characters',
      'VALIDATION_ERROR',
    );
  }

  const result = await jobService.createJob(req.user, req.body, {
    correlationId: req.correlationId,
    headerIdempotencyKey: rawHeaderKey || undefined,
  });

  logger.info(result.idempotentReplay ? 'Idempotent job replay returned' : 'Job created', {
    requestId: req.requestId,
    correlationId: result.job.correlationId,
    userId: req.user.id,
    jobId: result.job.id,
    status: result.job.status,
  });

  res.status(result.idempotentReplay ? 200 : 201).json(result);
}

export async function getJob(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const job = await jobService.getJobById(req.user, req.params.id);
  res.status(200).json({ job });
}

export async function getJobStatus(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const status = await jobService.getJobStatusSnapshot(req.user, req.params.id);
  res.status(200).json(status);
}

export async function listJobs(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const result = await jobService.listJobs(req.user, req.query as unknown as ListJobsQuery);
  res.status(200).json(result);
}

export async function cancelJob(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const result = await jobService.cancelJob(req.user, req.params.id);
  logger.info(
    result.cooperativeCancellation
      ? 'Cooperative job cancellation requested'
      : 'Job cancelled',
    {
      requestId: req.requestId,
      correlationId: result.job.correlationId,
      userId: req.user.id,
      jobId: result.job.id,
      status: result.job.status,
    },
  );
  res.status(200).json(result);
}
