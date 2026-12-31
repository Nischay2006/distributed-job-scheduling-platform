import { connectRedis, disconnectRedis } from './cache/redis.client';
import { kafkaEnv } from './config/kafka-env';
import { runtimeEnv } from './config/runtime-env';
import { disconnectDatabase } from './db/prisma';
import { startMetricsServer } from './observability/metrics';
import { SchedulerService } from './scheduler/scheduler.service';
import { logger } from './utils/logger';

const scheduler = new SchedulerService(
  runtimeEnv.schedulerId,
  kafkaEnv.KAFKA_JOB_READY_TOPIC,
  runtimeEnv.SCHEDULER_BATCH_SIZE,
  {
    jobStatusTopic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
    jobDlqTopic: kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
  },
);

const metricsServer = startMetricsServer(runtimeEnv.METRICS_PORT, 'job-scheduler-scheduler');

let isShuttingDown = false;
let duePollInFlight = false;
let recoveryPollInFlight = false;

async function runDuePoll(): Promise<void> {
  if (isShuttingDown || duePollInFlight) {
    return;
  }
  duePollInFlight = true;
  try {
    await scheduler.claimDueJobsAndEnqueueOutbox();
  } catch (err) {
    logger.error('Scheduler due-job poll failed', {
      schedulerId: runtimeEnv.schedulerId,
      err,
    });
  } finally {
    duePollInFlight = false;
  }
}

async function runRecoveryPoll(): Promise<void> {
  if (isShuttingDown || recoveryPollInFlight) {
    return;
  }
  recoveryPollInFlight = true;
  try {
    await scheduler.recoverExpiredLeases(
      runtimeEnv.RECOVERY_BATCH_SIZE,
      runtimeEnv.RETRY_BASE_DELAY_MS,
      runtimeEnv.RETRY_MAX_DELAY_MS,
      runtimeEnv.RETRY_JITTER_RATIO,
    );
  } catch (err) {
    logger.error('Scheduler lease recovery sweep failed', {
      schedulerId: runtimeEnv.schedulerId,
      err,
    });
  } finally {
    recoveryPollInFlight = false;
  }
}

let dueTimer: NodeJS.Timeout | null = null;
let recoveryTimer: NodeJS.Timeout | null = null;

async function start(): Promise<void> {
  await connectRedis();

  logger.info('Scheduler process started', {
    schedulerId: runtimeEnv.schedulerId,
    pollIntervalMs: runtimeEnv.SCHEDULER_POLL_INTERVAL_MS,
    batchSize: runtimeEnv.SCHEDULER_BATCH_SIZE,
    recoveryEnabled: runtimeEnv.ENABLE_RECOVERY_SWEEPER,
    recoveryIntervalMs: runtimeEnv.RECOVERY_POLL_INTERVAL_MS,
    retryJitterRatio: runtimeEnv.RETRY_JITTER_RATIO,
    jobReadyTopic: kafkaEnv.KAFKA_JOB_READY_TOPIC,
    jobStatusTopic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
    jobDlqTopic: kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
  });

  dueTimer = setInterval(() => {
    void runDuePoll();
  }, runtimeEnv.SCHEDULER_POLL_INTERVAL_MS);

  if (runtimeEnv.ENABLE_RECOVERY_SWEEPER) {
    recoveryTimer = setInterval(() => {
      void runRecoveryPoll();
    }, runtimeEnv.RECOVERY_POLL_INTERVAL_MS);
  }

  void runDuePoll();
}

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;
  if (dueTimer) clearInterval(dueTimer);
  if (recoveryTimer) clearInterval(recoveryTimer);

  logger.info('Scheduler graceful shutdown initiated', {
    schedulerId: runtimeEnv.schedulerId,
    signal,
  });

  const deadline = Date.now() + 8000;
  while ((duePollInFlight || recoveryPollInFlight) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  try {
    metricsServer?.close();
    await disconnectRedis();
    await disconnectDatabase();
    logger.info('Scheduler shut down cleanly', {
      schedulerId: runtimeEnv.schedulerId,
    });
    process.exit(0);
  } catch (err) {
    logger.error('Scheduler shutdown error', { err });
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
  logger.error('Scheduler failed to start', { err });
  process.exit(1);
});
