import { kafkaEnv } from './config/kafka-env';
import { runtimeEnv } from './config/runtime-env';
import { disconnectDatabase } from './db/prisma';
import { SchedulerService } from './scheduler/scheduler.service';
import { logger } from './utils/logger';

const scheduler = new SchedulerService(
  runtimeEnv.schedulerId,
  kafkaEnv.KAFKA_JOB_READY_TOPIC,
  runtimeEnv.SCHEDULER_BATCH_SIZE,
);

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

logger.info('Scheduler process started', {
  schedulerId: runtimeEnv.schedulerId,
  pollIntervalMs: runtimeEnv.SCHEDULER_POLL_INTERVAL_MS,
  batchSize: runtimeEnv.SCHEDULER_BATCH_SIZE,
  recoveryEnabled: runtimeEnv.ENABLE_RECOVERY_SWEEPER,
  recoveryIntervalMs: runtimeEnv.RECOVERY_POLL_INTERVAL_MS,
  jobReadyTopic: kafkaEnv.KAFKA_JOB_READY_TOPIC,
});

const dueTimer = setInterval(() => {
  void runDuePoll();
}, runtimeEnv.SCHEDULER_POLL_INTERVAL_MS);

const recoveryTimer = runtimeEnv.ENABLE_RECOVERY_SWEEPER
  ? setInterval(() => {
      void runRecoveryPoll();
    }, runtimeEnv.RECOVERY_POLL_INTERVAL_MS)
  : null;

void runDuePoll();

async function shutdown(signal: string): Promise<void> {
  if (isShuttingDown) {
    return;
  }
  isShuttingDown = true;
  clearInterval(dueTimer);
  if (recoveryTimer) {
    clearInterval(recoveryTimer);
  }

  logger.info('Scheduler graceful shutdown initiated', {
    schedulerId: runtimeEnv.schedulerId,
    signal,
  });

  // Brief wait for any active short DB transaction to finish cleanly.
  const deadline = Date.now() + 8000;
  while ((duePollInFlight || recoveryPollInFlight) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  try {
    await disconnectDatabase();
    logger.info('Scheduler database disconnected cleanly', {
      schedulerId: runtimeEnv.schedulerId,
    });
    process.exit(0);
  } catch (err) {
    logger.error('Scheduler error disconnecting database', { err });
    process.exit(1);
  }
}

process.on('SIGINT', () => {
  void shutdown('SIGINT');
});
process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});
