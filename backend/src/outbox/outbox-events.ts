import crypto from 'crypto';
import { JobStatus, Prisma } from '@prisma/client';
import {
  JOB_DEAD_LETTERED_EVENT_TYPE,
  JOB_STATUS_CHANGED_EVENT_TYPE,
} from '../messaging/events';

export async function enqueueJobStatusOutboxEvent(
  tx: Prisma.TransactionClient,
  params: {
    topic: string;
    jobId: string;
    userId: string;
    jobType: string;
    status: JobStatus;
    attemptCount: number;
    maxAttempts: number;
    correlationId: string;
    occurredAt?: Date;
  },
): Promise<string> {
  const eventId = crypto.randomUUID();
  const occurredAt = params.occurredAt ?? new Date();

  const payload = {
    eventId,
    eventType: JOB_STATUS_CHANGED_EVENT_TYPE,
    jobId: params.jobId,
    userId: params.userId,
    jobType: params.jobType,
    status: params.status,
    attemptCount: params.attemptCount,
    maxAttempts: params.maxAttempts,
    correlationId: params.correlationId,
    occurredAt: occurredAt.toISOString(),
    version: 1,
  };

  await tx.outboxEvent.create({
    data: {
      id: eventId,
      eventType: JOB_STATUS_CHANGED_EVENT_TYPE,
      aggregateType: 'JOB',
      aggregateId: params.jobId,
      topic: params.topic,
      partitionKey: params.jobId,
      payload,
      correlationId: params.correlationId,
    },
  });

  return eventId;
}

export async function enqueueDlqOutboxEvent(
  tx: Prisma.TransactionClient,
  params: {
    topic: string;
    dlqEntryId: string;
    jobId: string;
    userId: string;
    jobType: string;
    attemptNumber: number;
    workerId: string | null;
    errorCode: string;
    errorMessage: string;
    correlationId: string;
    quarantinedAt?: Date;
  },
): Promise<string> {
  const eventId = crypto.randomUUID();
  const quarantinedAt = params.quarantinedAt ?? new Date();

  const payload = {
    eventId,
    eventType: JOB_DEAD_LETTERED_EVENT_TYPE,
    dlqEntryId: params.dlqEntryId,
    jobId: params.jobId,
    userId: params.userId,
    jobType: params.jobType,
    attemptNumber: params.attemptNumber,
    workerId: params.workerId,
    errorCode: params.errorCode,
    errorMessage: params.errorMessage.slice(0, 1000),
    correlationId: params.correlationId,
    quarantinedAt: quarantinedAt.toISOString(),
    version: 1,
  };

  await tx.outboxEvent.create({
    data: {
      id: eventId,
      eventType: JOB_DEAD_LETTERED_EVENT_TYPE,
      aggregateType: 'JOB',
      aggregateId: params.jobId,
      topic: params.topic,
      partitionKey: params.jobId,
      payload,
      correlationId: params.correlationId,
    },
  });

  return eventId;
}
