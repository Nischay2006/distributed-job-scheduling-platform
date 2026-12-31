import { kafkaEnv } from '../config/kafka-env';
import { parseJobStatusChangedEvent } from '../messaging/events';
import { ensureTopicsExist } from '../messaging/kafka.admin';
import { createKafkaClient } from '../messaging/kafka.client';
import { KafkaMessageConsumer } from '../messaging/kafka.consumer';
import { logger } from '../utils/logger';
import { emitJobUpdatedEvent } from './socket.server';

let statusConsumer: KafkaMessageConsumer | null = null;

/**
 * Bridges Kafka `job.status` lifecycle events (originating from PostgreSQL
 * transactional outbox across API, Scheduler, and Workers) to authenticated
 * user-scoped Socket.IO rooms.
 */
export async function startStatusEventBridge(): Promise<void> {
  const kafka = createKafkaClient('api-status-bridge');
  await ensureTopicsExist(kafka);

  const consumer = new KafkaMessageConsumer(
    kafka,
    kafkaEnv.KAFKA_STATUS_CONSUMER_GROUP,
    kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
  );

  await consumer.start(async (ctx) => {
    const parsed = parseJobStatusChangedEvent(ctx.value);
    if (!parsed.success) {
      logger.warn('Skipping invalid job.status event in Socket.IO bridge', {
        topic: ctx.topic,
        partition: ctx.partition,
        offset: ctx.offset,
        reason: parsed.error,
      });
      await ctx.commitOffset();
      return;
    }

    const event = parsed.data;
    emitJobUpdatedEvent({
      jobId: event.jobId,
      userId: event.userId,
      jobType: event.jobType,
      status: event.status,
      attemptCount: event.attemptCount,
      maxAttempts: event.maxAttempts,
      correlationId: event.correlationId,
      timestamp: event.occurredAt,
    });

    await ctx.commitOffset();
  });

  statusConsumer = consumer;
  logger.info('Socket.IO Kafka status event bridge started', {
    topic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
    groupId: kafkaEnv.KAFKA_STATUS_CONSUMER_GROUP,
  });
}

export async function stopStatusEventBridge(): Promise<void> {
  if (!statusConsumer) {
    return;
  }
  const active = statusConsumer;
  statusConsumer = null;
  await active.stop();
}
