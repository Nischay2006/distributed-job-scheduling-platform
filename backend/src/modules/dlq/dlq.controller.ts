import { Request, Response } from 'express';
import { AppError } from '../../utils/app-error';
import { logger } from '../../utils/logger';
import { ListDlqQuery } from './dlq.schemas';
import { dlqService } from './dlq.service';

export async function listDlqEntries(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const result = await dlqService.listDeadLettered(
    req.user,
    req.query as unknown as ListDlqQuery,
  );
  res.status(200).json(result);
}

export async function replayJob(req: Request, res: Response): Promise<void> {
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

  const result = await dlqService.replayDeadLetteredJob(req.user, req.params.id, req.body, {
    headerIdempotencyKey: rawHeaderKey || undefined,
  });

  logger.info(
    result.idempotentReplay
      ? 'Idempotent DLQ replay returned existing state'
      : 'Dead-lettered job replayed back to SCHEDULED',
    {
      requestId: req.requestId,
      correlationId: result.job.correlationId,
      userId: req.user.id,
      jobId: result.job.id,
      dlqEntryId: result.dlqEntry?.id ?? null,
      status: result.job.status,
      maxAttempts: result.job.maxAttempts,
    },
  );

  res.status(200).json(result);
}
