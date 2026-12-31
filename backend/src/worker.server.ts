import { connectRedis, disconnectRedis } from './cache/redis.client';
import { kafkaEnv } from './config/kafka-env';
import { runtimeEnv } from './config/runtime-env';
import { disconnectDatabase } from './db/prisma';
import { ensureTopicsExist } from './messaging/kafka.admin';
import { createKafkaClient } from './messaging/kafka.client';
import { KafkaMessageConsumer } from './messaging/kafka.consumer';
import { startMetricsServer } from './observability/metrics';
import { createDefaultHandlerRegistry } from './worker/handler.registry';
import { WorkerExecutionService } from './worker/worker.service';
import { logger } from './utils/logger';

const registry = createDefaultHandlerRegistry();
const executionService = new WorkerExecutionService(
  {
    workerId: runtimeEnv.workerId,
    leaseMs: runtimeEnv.WORKER_LEASE_MS,
    heartbeatIntervalMs: runtimeEnv.workerHeartbeatIntervalMs,
    retryBaseDelayMs: runtimeEnv.RETRY_BASE_DELAY_MS,
    retryMaxDelayMs: runtimeEnv.RETRY_MAX_DELAY_MS,
    retryJitterRatio: runtimeEnv.RETRY_JITTER_RATIO,
    jobStatusTopic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
    jobDlqTopic: kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
  },
  registry,
);

const kafka = createKafkaClient(`worker-${runtimeEnv.workerId}`);
const consumer = new KafkaMessageConsumer(
  kafka,
  kafkaEnv.KAFKA_CONSUMER_GROUP,
  kafkaEnv.KAFKA_JOB_READY_TOPIC,
);

const metricsServer = startMetricsServer(runtimeEnv.METRICS_PORT, 'job-scheduler-worker');

let isShuttingDown = false;

async function start(): Promise<void> {
  await connectRedis();
  await ensureTopicsExist(kafka);

  logger.info('Worker process starting', {
    workerId: runtimeEnv.workerId,
    brokers: kafkaEnv.brokers,
    topic: kafkaEnv.KAFKA_JOB_READY_TOPIC,
    statusTopic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
    dlqTopic: kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
    consumerGroup: kafkaEnv.KAFKA_CONSUMER_GROUP,
    leaseMs: runtimeEnv.WORKER_LEASE_MS,
    heartbeatIntervalMs: runtimeEnv.workerHeartbeatIntervalMs,
    retryJitterRatio: runtimeEnv.RETRY_JITTER_RATIO,
    registeredHandlers: registry.listTypes(),
  });

  await consumer.start(
    async (ctx) => {
      if (isShuttingDown) {
        return;
      }
      await executionService.handleKafkaMessage(ctx);
    },
    {
      partitionsConsumedConcurrently: runtimeEnv.WORKER_MAX_CONCURRENCY,
    },
  );
}

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;

  logger.info('Worker graceful shutdown initiated', {
    workerId: runtimeEnv.workerId,
    signal,
  });

  try {
    executionService.stopAllHeartbeats();
    metricsServer?.close();
    await consumer.stop();
    await disconnectRedis();
    await disconnectDatabase();
    logger.info('Worker disconnected cleanly', {
      workerId: runtimeEnv.workerId,
    });
    process.exit(0);
  } catch (err) {
    logger.error('Worker shutdown error', {
      workerId: runtimeEnv.workerId,
      err,
    });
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
  logger.error('Worker failed to start', {
    workerId: runtimeEnv.workerId,
    err,
  });
  process.exit(1);
});
