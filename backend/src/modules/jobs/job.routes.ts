import { UserRole } from '@prisma/client';
import { Router } from 'express';
import { authenticate, authorize } from '../../middleware/auth.middleware';
import { validate } from '../../middleware/validate.middleware';
import { asyncHandler } from '../../utils/async-handler';
import { replayJob } from '../dlq/dlq.controller';
import { replayJobBodySchema } from '../dlq/dlq.schemas';
import { cancelJob, createJob, getJob, getJobStatus, listJobs } from './job.controller';
import { createJobSchema, jobIdParamsSchema, listJobsQuerySchema } from './job.schemas';

export const jobRouter = Router();

jobRouter.use(authenticate, authorize(UserRole.USER, UserRole.ADMIN));

jobRouter.post('/', validate({ body: createJobSchema }), asyncHandler(createJob));
jobRouter.get('/', validate({ query: listJobsQuerySchema }), asyncHandler(listJobs));
jobRouter.get('/:id', validate({ params: jobIdParamsSchema }), asyncHandler(getJob));
jobRouter.get('/:id/status', validate({ params: jobIdParamsSchema }), asyncHandler(getJobStatus));
jobRouter.post('/:id/cancel', validate({ params: jobIdParamsSchema }), asyncHandler(cancelJob));
jobRouter.post(
  '/:id/replay',
  validate({ params: jobIdParamsSchema, body: replayJobBodySchema }),
  asyncHandler(replayJob),
);
