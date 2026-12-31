import { kafkaEnv } from './config/kafka-env';
import { runtimeEnv } from './config/runtime-env';
import { disconnectDatabase } from './db/prisma';
import { ensureTopicsExist } from './messaging/kafka.admin';
import { createKafkaClient } from './messaging/kafka.client';
import { KafkaMessagePublisher } from './messaging/kafka.producer';
import { startMetricsServer } from './observability/metrics';
import { OutboxPublisherService } from './outbox/outbox-publisher.service';
import { logger } from './utils/logger';

const kafka = createKafkaClient(`outbox-${runtimeEnv.outboxPublisherId}`);
const kafkaPublisher = new KafkaMessagePublisher(kafka);
const outboxService = new OutboxPublisherService(kafkaPublisher, {
  publisherId: runtimeEnv.outboxPublisherId,
  batchSize: runtimeEnv.OUTBOX_BATCH_SIZE,
  claimLeaseMs: runtimeEnv.OUTBOX_CLAIM_LEASE_MS,
  retryBaseDelayMs: runtimeEnv.OUTBOX_RETRY_BASE_DELAY_MS,
  retryMaxDelayMs: runtimeEnv.OUTBOX_RETRY_MAX_DELAY_MS,
});

const metricsServer = startMetricsServer(runtimeEnv.METRICS_PORT, 'job-scheduler-outbox-publisher');

let isShuttingDown = false;
let pollInFlight = false;
let pollTimer: NodeJS.Timeout | null = null;

async function runPoll(): Promise<void> {
  if (isShuttingDown || pollInFlight) {
    return;
  }
  pollInFlight = true;
  try {
    await outboxService.publishPendingBatch();
  } catch (err) {
    logger.error('Outbox publisher poll cycle failed', {
      publisherId: runtimeEnv.outboxPublisherId,
      err,
    });
  } finally {
    pollInFlight = false;
  }
}

async function start(): Promise<void> {
  await ensureTopicsExist(kafka);
  await kafkaPublisher.connect();

  logger.info('Outbox publisher process started', {
    publisherId: runtimeEnv.outboxPublisherId,
    brokers: kafkaEnv.brokers,
    topics: [
      kafkaEnv.KAFKA_JOB_READY_TOPIC,
      kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
      kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
    ],
    pollIntervalMs: runtimeEnv.OUTBOX_POLL_INTERVAL_MS,
    batchSize: runtimeEnv.OUTBOX_BATCH_SIZE,
    claimLeaseMs: runtimeEnv.OUTBOX_CLAIM_LEASE_MS,
  });

  pollTimer = setInterval(() => {
    void runPoll();
  }, runtimeEnv.OUTBOX_POLL_INTERVAL_MS);

  void runPoll();
}

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;
  if (pollTimer) {
    clearInterval(pollTimer);
  }

  logger.info('Outbox publisher graceful shutdown initiated', {
    publisherId: runtimeEnv.outboxPublisherId,
    signal,
  });

  const deadline = Date.now() + 8000;
  while (pollInFlight && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  try {
    metricsServer?.close();
    await kafkaPublisher.disconnect();
    await disconnectDatabase();
    logger.info('Outbox publisher disconnected cleanly', {
      publisherId: runtimeEnv.outboxPublisherId,
    });
    process.exit(0);
  } catch (err) {
    logger.error('Outbox publisher shutdown error', { err });
    process.exit(1);
  }
}

process.on('SIGINT', () => {
  void shutdown('SIGINT');
});
process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});

start().catch((err) => {
  logger.error('Outbox publisher failed to start', {
    publisherId: runtimeEnv.outboxPublisherId,
    err,
  });
  process.exit(1);
});
