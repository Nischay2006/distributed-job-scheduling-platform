import { AttemptStatus, JobStatus, OutboxEventStatus } from '@prisma/client';
import crypto from 'crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

const runIntegration = process.env.RUN_INTEGRATION_TESTS === 'true';

/**
 * Real PostgreSQL + Kafka integration tests verifying Day 4 concurrency,
 * transactional outbox, idempotency, execution attempts, and lease recovery.
 *
 * Run against local Docker Compose Postgres + Kafka:
 *   $env:RUN_INTEGRATION_TESTS="true"
 *   $env:DATABASE_URL="postgresql://postgres:<password>@localhost:5432/job_scheduler?schema=public"
 *   $env:KAFKA_BROKERS="localhost:9092"
 *   npx vitest run tests/integration
 */
const describeIntegration = runIntegration ? describe : describe.skip;

describeIntegration('Day 4 Scheduler + Outbox + Kafka + Worker integration', () => {
  let prisma: typeof import('../../src/db/prisma').prisma;
  let disconnectDatabase: typeof import('../../src/db/prisma').disconnectDatabase;
  let SchedulerService: typeof import('../../src/scheduler/scheduler.service').SchedulerService;
  let OutboxPublisherService: typeof import('../../src/outbox/outbox-publisher.service').OutboxPublisherService;
  let WorkerExecutionService: typeof import('../../src/worker/worker.service').WorkerExecutionService;
  let createKafkaClient: typeof import('../../src/messaging/kafka.client').createKafkaClient;
  let ensureTopicsExist: typeof import('../../src/messaging/kafka.admin').ensureTopicsExist;
  let KafkaMessagePublisher: typeof import('../../src/messaging/kafka.producer').KafkaMessagePublisher;

  const testTopic = `job.dispatch.int.${crypto.randomUUID().slice(0, 8)}`;
  let testUserId = '';

  beforeAll(async () => {
    const dbMod = await import('../../src/db/prisma');
    prisma = dbMod.prisma;
    disconnectDatabase = dbMod.disconnectDatabase;

    SchedulerService = (await import('../../src/scheduler/scheduler.service')).SchedulerService;
    OutboxPublisherService = (await import('../../src/outbox/outbox-publisher.service')).OutboxPublisherService;
    WorkerExecutionService = (await import('../../src/worker/worker.service')).WorkerExecutionService;
    createKafkaClient = (await import('../../src/messaging/kafka.client')).createKafkaClient;
    ensureTopicsExist = (await import('../../src/messaging/kafka.admin')).ensureTopicsExist;
    KafkaMessagePublisher = (await import('../../src/messaging/kafka.producer')).KafkaMessagePublisher;

    const user = await prisma.user.create({
      data: {
        email: `int-${crypto.randomUUID().slice(0, 8)}@example.com`,
        passwordHash: 'test-hash-not-used-for-login',
        fullName: 'Integration Test User',
      },
    });
    testUserId = user.id;

    const kafka = createKafkaClient('integration-admin');
    await ensureTopicsExist(kafka, [
      { topic: testTopic, numPartitions: 3, replicationFactor: 1 },
    ]);
  });

  beforeEach(async () => {
    await prisma.outboxEvent.deleteMany({});
    await prisma.jobAttempt.deleteMany({});
    await prisma.job.deleteMany({});
  });

  afterAll(async () => {
    if (testUserId && prisma) {
      await prisma.outboxEvent.deleteMany({});
      await prisma.jobAttempt.deleteMany({});
      await prisma.job.deleteMany({ where: { userId: testUserId } });
      await prisma.user.delete({ where: { id: testUserId } });
      await disconnectDatabase();
    }
  });

  async function createJob(overrides: Partial<{
    jobType: string;
    payload: Record<string, unknown>;
    nextRunAt: Date;
    maxAttempts: number;
  }> = {}) {
    const runAt = overrides.nextRunAt ?? new Date(Date.now() - 1000);
    return prisma.job.create({
      data: {
        userId: testUserId,
        jobType: overrides.jobType ?? 'report.generate',
        payload: (overrides.payload ?? { reportId: 'r-int', simulateDelayMs: 0 }) as never,
        status: JobStatus.SCHEDULED,
        correlationId: crypto.randomUUID(),
        scheduledAt: runAt,
        nextRunAt: runAt,
        maxAttempts: overrides.maxAttempts ?? 3,
      },
    });
  }

  it('claims due jobs atomically, ignores future jobs, and prevents concurrent double-claims', async () => {
    const dueJob = await createJob({ nextRunAt: new Date(Date.now() - 5000) });
    const futureJob = await createJob({ nextRunAt: new Date(Date.now() + 60_000) });

    const schedulerA = new SchedulerService('sched-a', testTopic, 10);
    const schedulerB = new SchedulerService('sched-b', testTopic, 10);

    const [claimedA, claimedB] = await Promise.all([
      schedulerA.claimDueJobsAndEnqueueOutbox(),
      schedulerB.claimDueJobsAndEnqueueOutbox(),
    ]);

    const allClaimedIds = [...claimedA, ...claimedB].map((c) => c.jobId);
    expect(allClaimedIds).toEqual([dueJob.id]);
    expect(allClaimedIds).not.toContain(futureJob.id);

    const refreshedDue = await prisma.job.findUniqueOrThrow({ where: { id: dueJob.id } });
    const refreshedFuture = await prisma.job.findUniqueOrThrow({ where: { id: futureJob.id } });
    expect(refreshedDue.status).toBe(JobStatus.QUEUED);
    expect(refreshedFuture.status).toBe(JobStatus.SCHEDULED);

    const outboxEvents = await prisma.outboxEvent.findMany({ where: { aggregateId: dueJob.id } });
    expect(outboxEvents).toHaveLength(1);
    expect(outboxEvents[0].status).toBe(OutboxEventStatus.PENDING);
  });

  it('publishes pending outbox events to real Kafka and prevents duplicate worker claims', async () => {
    const job = await createJob();
    const scheduler = new SchedulerService('sched-1', testTopic, 10);
    await scheduler.claimDueJobsAndEnqueueOutbox();

    const kafka = createKafkaClient('integration-pub');
    const publisher = new KafkaMessagePublisher(kafka);
    await publisher.connect();
    try {
      const outboxService = new OutboxPublisherService(publisher, {
        publisherId: 'pub-int-1',
        batchSize: 10,
        claimLeaseMs: 30000,
        retryBaseDelayMs: 1000,
        retryMaxDelayMs: 10000,
      });

      const summary = await outboxService.publishPendingBatch();
      expect(summary.published).toBe(1);

      const storedOutbox = await prisma.outboxEvent.findFirstOrThrow({
        where: { aggregateId: job.id },
      });
      expect(storedOutbox.status).toBe(OutboxEventStatus.PUBLISHED);
      expect(storedOutbox.publishedAt).not.toBeNull();
    } finally {
      await publisher.disconnect();
    }

    const workerA = new WorkerExecutionService({
      workerId: 'worker-a',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
    });
    const workerB = new WorkerExecutionService({
      workerId: 'worker-b',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
    });

    const [claimA, claimB] = await Promise.all([
      workerA.claimJobForExecution(job.id),
      workerB.claimJobForExecution(job.id),
    ]);

    const claimedCount = [claimA, claimB].filter((c) => c.status === 'CLAIMED').length;
    const skippedCount = [claimA, claimB].filter((c) => c.status === 'SKIPPED').length;
    expect(claimedCount).toBe(1);
    expect(skippedCount).toBe(1);

    const attempts = await prisma.jobAttempt.findMany({ where: { jobId: job.id } });
    expect(attempts).toHaveLength(1);
  });

  it('executes a job end-to-end, ignores duplicate delivery, and handles invalid messages safely', async () => {
    const job = await createJob({ payload: { reportId: 'e2e-1', itemCount: 5, simulateDelayMs: 0 } });
    const scheduler = new SchedulerService('sched-e2e', testTopic, 10);
    const [claimed] = await scheduler.claimDueJobsAndEnqueueOutbox();
    const outbox = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: claimed.outboxEventId } });

    const worker = new WorkerExecutionService({
      workerId: 'worker-e2e',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
    });

    const commitFirst = vi.fn(async () => undefined);
    await worker.handleKafkaMessage({
      topic: testTopic,
      partition: 0,
      offset: '0',
      key: job.id,
      value: Buffer.from(JSON.stringify(outbox.payload)),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: commitFirst,
    });

    expect(commitFirst).toHaveBeenCalledTimes(1);
    const completedJob = await prisma.job.findUniqueOrThrow({
      where: { id: job.id },
      include: { attempts: true },
    });
    expect(completedJob.status).toBe(JobStatus.COMPLETED);
    expect(completedJob.attempts).toHaveLength(1);
    expect(completedJob.attempts[0].status).toBe(AttemptStatus.COMPLETED);

    // Duplicate message must skip safely and commit offset without adding a second attempt.
    const commitDup = vi.fn(async () => undefined);
    await worker.handleKafkaMessage({
      topic: testTopic,
      partition: 0,
      offset: '1',
      key: job.id,
      value: Buffer.from(JSON.stringify(outbox.payload)),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: commitDup,
    });
    expect(commitDup).toHaveBeenCalledTimes(1);
    expect(await prisma.jobAttempt.count({ where: { jobId: job.id } })).toBe(1);

    // Invalid message must be acknowledged without crashing the consumer loop.
    const commitInvalid = vi.fn(async () => undefined);
    await worker.handleKafkaMessage({
      topic: testTopic,
      partition: 0,
      offset: '2',
      key: null,
      value: Buffer.from('not-json'),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: commitInvalid,
    });
    expect(commitInvalid).toHaveBeenCalledTimes(1);
  });

  it('records failed attempt and recovers expired RUNNING lease', async () => {
    const failingJob = await createJob({
      jobType: 'job.fail_test',
      payload: { failUntilAttempt: 5, retryable: false },
      maxAttempts: 2,
    });
    const scheduler = new SchedulerService('sched-fail', testTopic, 10);
    const [claimed] = await scheduler.claimDueJobsAndEnqueueOutbox();
    const outbox = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: claimed.outboxEventId } });

    const worker = new WorkerExecutionService({
      workerId: 'worker-fail',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
    });

    await worker.handleKafkaMessage({
      topic: testTopic,
      partition: 0,
      offset: '10',
      key: failingJob.id,
      value: Buffer.from(JSON.stringify(outbox.payload)),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: async () => undefined,
    });

    const failedState = await prisma.job.findUniqueOrThrow({
      where: { id: failingJob.id },
      include: { attempts: true },
    });
    expect(failedState.status).toBe(JobStatus.FAILED);
    expect(failedState.attempts[0].status).toBe(AttemptStatus.FAILED);

    // Simulate a crashed worker leaving a job stuck in RUNNING with an expired lease.
    const stuckJob = await createJob({ maxAttempts: 3 });
    await prisma.job.update({
      where: { id: stuckJob.id },
      data: {
        status: JobStatus.RUNNING,
        attemptCount: 1,
        leaseOwner: 'crashed-worker',
        leaseExpiresAt: new Date(Date.now() - 5000),
        fencingToken: 1,
      },
    });
    await prisma.jobAttempt.create({
      data: {
        jobId: stuckJob.id,
        attemptNumber: 1,
        workerId: 'crashed-worker',
        fencingToken: 1,
        status: AttemptStatus.RUNNING,
      },
    });

    const recovered = await scheduler.recoverExpiredLeases(10, 1000, 10000);
    expect(recovered).toHaveLength(1);
    expect(recovered[0].newStatus).toBe(JobStatus.SCHEDULED);
    expect(recovered[0].newFencingToken).toBe(2);

    const afterRecovery = await prisma.job.findUniqueOrThrow({
      where: { id: stuckJob.id },
      include: { attempts: true },
    });
    expect(afterRecovery.status).toBe(JobStatus.SCHEDULED);
    expect(afterRecovery.leaseOwner).toBeNull();
    expect(afterRecovery.attempts[0].status).toBe(AttemptStatus.TIMED_OUT);
    expect(afterRecovery.attempts[0].durationMs).not.toBeNull();

    // Retryable failure must reschedule with future nextRunAt (exponential backoff).
    const retryableJob = await createJob({
      jobType: 'job.fail_test',
      payload: { failUntilAttempt: 1, retryable: true },
      maxAttempts: 3,
    });
    const retryClaims = await scheduler.claimDueJobsAndEnqueueOutbox();
    const retryClaim = retryClaims.find((c) => c.jobId === retryableJob.id);
    expect(retryClaim).toBeDefined();
    const retryOutbox = await prisma.outboxEvent.findUniqueOrThrow({
      where: { id: retryClaim!.outboxEventId },
    });
    const beforeFailureMs = Date.now();
    await worker.handleKafkaMessage({
      topic: testTopic,
      partition: 0,
      offset: '11',
      key: retryableJob.id,
      value: Buffer.from(JSON.stringify(retryOutbox.payload)),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: async () => undefined,
    });

    const afterRetrySchedule = await prisma.job.findUniqueOrThrow({
      where: { id: retryableJob.id },
      include: { attempts: true },
    });
    expect(afterRetrySchedule.status).toBe(JobStatus.SCHEDULED);
    expect(afterRetrySchedule.attemptCount).toBe(1);
    expect(afterRetrySchedule.nextRunAt).not.toBeNull();
    expect(afterRetrySchedule.nextRunAt!.getTime()).toBeGreaterThan(beforeFailureMs);
    expect(afterRetrySchedule.attempts[0].status).toBe(AttemptStatus.FAILED);
  });
});
