import { UserRole } from '@prisma/client';
import { Router } from 'express';
import { authenticate, authorize } from '../../middleware/auth.middleware';
import { validate } from '../../middleware/validate.middleware';
import { asyncHandler } from '../../utils/async-handler';
import { listDlqEntries } from './dlq.controller';
import { listDlqQuerySchema } from './dlq.schemas';

export const dlqRouter = Router();

dlqRouter.use(authenticate, authorize(UserRole.USER, UserRole.ADMIN));
dlqRouter.get('/', validate({ query: listDlqQuerySchema }), asyncHandler(listDlqEntries));
