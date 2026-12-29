import { Router } from 'express';
import { asyncHandler } from '../../utils/async-handler';
import { getHealth, getReadiness } from './health.controller';

export const healthRouter = Router();

healthRouter.get('/health', getHealth);
healthRouter.get('/healthz', getHealth);
healthRouter.get('/readyz', asyncHandler(getReadiness));
