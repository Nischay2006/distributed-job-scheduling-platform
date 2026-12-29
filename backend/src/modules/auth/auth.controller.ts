import { Request, Response } from 'express';
import { AppError } from '../../utils/app-error';
import { logger } from '../../utils/logger';
import { authService } from './auth.service';

export async function register(req: Request, res: Response): Promise<void> {
  const result = await authService.register(req.body);
  logger.info('User registered', {
    requestId: req.requestId,
    userId: result.user.id,
    role: result.user.role,
  });
  res.status(201).json(result);
}

export async function login(req: Request, res: Response): Promise<void> {
  const result = await authService.login(req.body);
  logger.info('User logged in', {
    requestId: req.requestId,
    userId: result.user.id,
    role: result.user.role,
  });
  res.status(200).json(result);
}

export async function getMe(req: Request, res: Response): Promise<void> {
  if (!req.user) {
    throw AppError.unauthorized();
  }
  const user = await authService.getCurrentUser(req.user.id);
  res.status(200).json({ user });
}
