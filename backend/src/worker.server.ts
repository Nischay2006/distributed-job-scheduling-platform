import { kafkaEnv } from './config/kafka-env';
import { runtimeEnv } from './config/runtime-env';
import { disconnectDatabase } from './db/prisma';
import { ensureTopicsExist } from './messaging/kafka.admin';
import { createKafkaClient } from './messaging/kafka.client';
import { KafkaMessageConsumer } from './messaging/kafka.consumer';
import { createDefaultHandlerRegistry } from './worker/handler.registry';
import { WorkerExecutionService } from './worker/worker.service';
import { logger } from './utils/logger';

const registry = createDefaultHandlerRegistry();
const executionService = new WorkerExecutionService(
  {
    workerId: runtimeEnv.workerId,
    leaseMs: runtimeEnv.WORKER_LEASE_MS,
    retryBaseDelayMs: runtimeEnv.RETRY_BASE_DELAY_MS,
    retryMaxDelayMs: runtimeEnv.RETRY_MAX_DELAY_MS,
  },
  registry,
);

const kafka = createKafkaClient(`worker-${runtimeEnv.workerId}`);
const consumer = new KafkaMessageConsumer(
  kafka,
  kafkaEnv.KAFKA_CONSUMER_GROUP,
  kafkaEnv.KAFKA_JOB_READY_TOPIC,
);

let isShuttingDown = false;

async function start(): Promise<void> {
  await ensureTopicsExist(kafka);

  logger.info('Worker process starting', {
    workerId: runtimeEnv.workerId,
    brokers: kafkaEnv.brokers,
    topic: kafkaEnv.KAFKA_JOB_READY_TOPIC,
    consumerGroup: kafkaEnv.KAFKA_CONSUMER_GROUP,
    leaseMs: runtimeEnv.WORKER_LEASE_MS,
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
    await consumer.stop();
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
