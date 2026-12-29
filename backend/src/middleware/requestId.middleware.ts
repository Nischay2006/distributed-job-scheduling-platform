import crypto from 'crypto';
import { NextFunction, Request, Response } from 'express';

declare global {
  namespace Express {
    interface Request {
      requestId: string;
      correlationId: string;
    }
  }
}

export function requestIdMiddleware(req: Request, res: Response, next: NextFunction): void {
  const incomingRequestId = req.header('x-request-id')?.trim();
  const incomingCorrelationId = req.header('x-correlation-id')?.trim();

  req.requestId = incomingRequestId && incomingRequestId.length <= 128
    ? incomingRequestId
    : crypto.randomUUID();
  req.correlationId = incomingCorrelationId && incomingCorrelationId.length <= 128
    ? incomingCorrelationId
    : req.requestId;

  res.setHeader('X-Request-Id', req.requestId);
  res.setHeader('X-Correlation-Id', req.correlationId);
  next();
}
