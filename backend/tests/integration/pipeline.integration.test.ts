import { AttemptStatus, JobStatus, OutboxEventStatus, UserRole } from '@prisma/client';
import crypto from 'crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

const runIntegration = process.env.RUN_INTEGRATION_TESTS === 'true';

/**
 * Real PostgreSQL + Kafka integration tests verifying Day 4 & Day 5 reliability:
 * - Scheduler claiming & SKIP LOCKED concurrency protection
 * - Transactional Outbox publishing to real Kafka
 * - Worker idempotency, fencing tokens, lease renewal, and crash recovery
 * - Retry backoff + DLQ routing (`DEAD_LETTERED` + `dlq_entries` + `job.dlq` outbox)
 * - Manual DLQ replay with history preservation & concurrent duplicate prevention
 */
const describeIntegration = runIntegration ? describe : describe.skip;

describeIntegration('Day 4 & Day 5 Scheduler + Outbox + Kafka + Worker + DLQ integration', () => {
  let prisma: typeof import('../../src/db/prisma').prisma;
  let disconnectDatabase: typeof import('../../src/db/prisma').disconnectDatabase;
  let SchedulerService: typeof import('../../src/scheduler/scheduler.service').SchedulerService;
  let OutboxPublisherService: typeof import('../../src/outbox/outbox-publisher.service').OutboxPublisherService;
  let WorkerExecutionService: typeof import('../../src/worker/worker.service').WorkerExecutionService;
  let DlqService: typeof import('../../src/modules/dlq/dlq.service').DlqService;
  let createKafkaClient: typeof import('../../src/messaging/kafka.client').createKafkaClient;
  let ensureTopicsExist: typeof import('../../src/messaging/kafka.admin').ensureTopicsExist;
  let KafkaMessagePublisher: typeof import('../../src/messaging/kafka.producer').KafkaMessagePublisher;

  const suffix = crypto.randomUUID().slice(0, 8);
  const testReadyTopic = `job.dispatch.int.${suffix}`;
  const testStatusTopic = `job.status.int.${suffix}`;
  const testDlqTopic = `job.dlq.int.${suffix}`;
  let testUserId = '';
  let testUserEmail = '';

  beforeAll(async () => {
    const dbMod = await import('../../src/db/prisma');
    prisma = dbMod.prisma;
    disconnectDatabase = dbMod.disconnectDatabase;

    SchedulerService = (await import('../../src/scheduler/scheduler.service')).SchedulerService;
    OutboxPublisherService = (await import('../../src/outbox/outbox-publisher.service')).OutboxPublisherService;
    WorkerExecutionService = (await import('../../src/worker/worker.service')).WorkerExecutionService;
    DlqService = (await import('../../src/modules/dlq/dlq.service')).DlqService;
    createKafkaClient = (await import('../../src/messaging/kafka.client')).createKafkaClient;
    ensureTopicsExist = (await import('../../src/messaging/kafka.admin')).ensureTopicsExist;
    KafkaMessagePublisher = (await import('../../src/messaging/kafka.producer')).KafkaMessagePublisher;

    testUserEmail = `int-${suffix}@example.com`;
    const user = await prisma.user.create({
      data: {
        email: testUserEmail,
        passwordHash: 'test-hash-not-used-for-login',
        fullName: 'Integration Test User',
      },
    });
    testUserId = user.id;

    const kafka = createKafkaClient('integration-admin');
    await ensureTopicsExist(kafka, [
      { topic: testReadyTopic, numPartitions: 3, replicationFactor: 1 },
      { topic: testStatusTopic, numPartitions: 3, replicationFactor: 1 },
      { topic: testDlqTopic, numPartitions: 3, replicationFactor: 1 },
    ]);
  });

  beforeEach(async () => {
    await prisma.dlqEntry.deleteMany({});
    await prisma.outboxEvent.deleteMany({});
    await prisma.jobAttempt.deleteMany({});
    await prisma.job.deleteMany({});
  });

  afterAll(async () => {
    if (testUserId && prisma) {
      await prisma.dlqEntry.deleteMany({});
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

    const schedulerA = new SchedulerService('sched-a', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });
    const schedulerB = new SchedulerService('sched-b', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });

    const [claimedA, claimedB] = await Promise.all([
      schedulerA.claimDueJobsAndEnqueueOutbox(),
      schedulerB.claimDueJobsAndEnqueueOutbox(),
    ]);

    const allClaimedIds = [...claimedA, ...claimedB].map((c) => c.jobId);
    expect(allClaimedIds).toEqual([dueJob.id]);
    expect(allClaimedIds).not.toContain(futureJob.id);

    const outboxEvents = await prisma.outboxEvent.findMany({
      where: { aggregateId: dueJob.id, eventType: 'JOB_READY' },
    });
    expect(outboxEvents).toHaveLength(1);
    expect(outboxEvents[0].status).toBe(OutboxEventStatus.PENDING);
  });

  it('publishes pending outbox events to real Kafka and prevents duplicate worker claims', async () => {
    const job = await createJob();
    const scheduler = new SchedulerService('sched-1', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });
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
      expect(summary.published).toBeGreaterThanOrEqual(1);

      const storedOutbox = await prisma.outboxEvent.findFirstOrThrow({
        where: { aggregateId: job.id, eventType: 'JOB_READY' },
      });
      expect(storedOutbox.status).toBe(OutboxEventStatus.PUBLISHED);
      expect(storedOutbox.publishedAt).not.toBeNull();
    } finally {
      await publisher.disconnect();
    }

    const workerOpts = {
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    };
    const workerA = new WorkerExecutionService({ ...workerOpts, workerId: 'worker-a' });
    const workerB = new WorkerExecutionService({ ...workerOpts, workerId: 'worker-b' });

    const [claimA, claimB] = await Promise.all([
      workerA.claimJobForExecution(job.id),
      workerB.claimJobForExecution(job.id),
    ]);

    const claimedCount = [claimA, claimB].filter((c) => c.status === 'CLAIMED').length;
    const skippedCount = [claimA, claimB].filter((c) => c.status === 'SKIPPED').length;
    expect(claimedCount).toBe(1);
    expect(skippedCount).toBe(1);
    expect(await prisma.jobAttempt.count({ where: { jobId: job.id } })).toBe(1);
  });

  it('renews active leases only when fencing token matches and rejects stale workers', async () => {
    const job = await createJob();
    const scheduler = new SchedulerService('sched-hb', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });
    await scheduler.claimDueJobsAndEnqueueOutbox();

    const worker = new WorkerExecutionService({
      workerId: 'worker-hb-1',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });

    const claim = await worker.claimJobForExecution(job.id);
    expect(claim.status).toBe('CLAIMED');
    if (claim.status !== 'CLAIMED') return;

    const extendedExpiry = new Date(Date.now() + 120_000);
    const renewedValid = await worker.renewLease({
      jobId: job.id,
      workerId: 'worker-hb-1',
      fencingToken: claim.job.fencing_token,
      newExpiresAt: extendedExpiry,
    });
    expect(renewedValid).toBe(true);

    const renewedWrongToken = await worker.renewLease({
      jobId: job.id,
      workerId: 'worker-hb-1',
      fencingToken: claim.job.fencing_token + 99,
      newExpiresAt: extendedExpiry,
    });
    expect(renewedWrongToken).toBe(false);

    const renewedWrongWorker = await worker.renewLease({
      jobId: job.id,
      workerId: 'other-worker',
      fencingToken: claim.job.fencing_token,
      newExpiresAt: extendedExpiry,
    });
    expect(renewedWrongWorker).toBe(false);
  });

  it('dead-letters non-retryable jobs via outbox and supports safe idempotent manual replay', async () => {
    const failingJob = await createJob({
      jobType: 'job.fail_test',
      payload: { failUntilAttempt: 1, retryable: false },
      maxAttempts: 2,
    });
    const scheduler = new SchedulerService('sched-dlq', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });
    const [claimed] = await scheduler.claimDueJobsAndEnqueueOutbox();
    const outbox = await prisma.outboxEvent.findUniqueOrThrow({
      where: { id: claimed.outboxEventId },
    });

    const worker = new WorkerExecutionService({
      workerId: 'worker-dlq',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });

    await worker.handleKafkaMessage({
      topic: testReadyTopic,
      partition: 0,
      offset: '10',
      key: failingJob.id,
      value: Buffer.from(JSON.stringify(outbox.payload)),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: async () => undefined,
    });

    const deadLettered = await prisma.job.findUniqueOrThrow({
      where: { id: failingJob.id },
      include: { attempts: true, dlqEntries: true },
    });
    expect(deadLettered.status).toBe(JobStatus.DEAD_LETTERED);
    expect(deadLettered.attempts).toHaveLength(1);
    expect(deadLettered.attempts[0].status).toBe(AttemptStatus.FAILED);
    expect(deadLettered.dlqEntries).toHaveLength(1);

    const dlqOutbox = await prisma.outboxEvent.findFirst({
      where: { aggregateId: failingJob.id, eventType: 'JOB_DEAD_LETTERED', topic: testDlqTopic },
    });
    expect(dlqOutbox).not.toBeNull();

    // Concurrent replay attempts: exactly one should succeed, one must fail with 409.
    const dlqService = new DlqService();
    const actor = { id: testUserId, email: testUserEmail, role: UserRole.USER };
    const [replayA, replayB] = await Promise.allSettled([
      dlqService.replayDeadLetteredJob(actor, failingJob.id, { additionalAttempts: 2 }, { jobStatusTopic: testStatusTopic }),
      dlqService.replayDeadLetteredJob(actor, failingJob.id, { additionalAttempts: 2 }, { jobStatusTopic: testStatusTopic }),
    ]);

    const fulfilled = [replayA, replayB].filter((r) => r.status === 'fulfilled');
    const rejected = [replayA, replayB].filter((r) => r.status === 'rejected');
    expect(fulfilled).toHaveLength(1);
    expect(rejected).toHaveLength(1);

    const afterReplay = await prisma.job.findUniqueOrThrow({
      where: { id: failingJob.id },
      include: { attempts: true },
    });
    expect(afterReplay.status).toBe(JobStatus.SCHEDULED);
    // Execution history MUST be preserved after replay.
    expect(afterReplay.attempts).toHaveLength(1);
  });

  it('recovers expired RUNNING leases, dead-letters exhausted leases, and skips invalid messages', async () => {
    const scheduler = new SchedulerService('sched-rec', testReadyTopic, 10, {
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });

    const stuckJob = await createJob({ maxAttempts: 2 });
    await prisma.job.update({
      where: { id: stuckJob.id },
      data: {
        status: JobStatus.RUNNING,
        attemptCount: 2,
        leaseOwner: 'crashed-worker',
        leaseExpiresAt: new Date(Date.now() - 5000),
        fencingToken: 1,
      },
    });
    await prisma.jobAttempt.create({
      data: {
        jobId: stuckJob.id,
        attemptNumber: 2,
        workerId: 'crashed-worker',
        fencingToken: 1,
        status: AttemptStatus.RUNNING,
      },
    });

    const recovered = await scheduler.recoverExpiredLeases(10, 1000, 10000);
    expect(recovered).toHaveLength(1);
    expect(recovered[0].newStatus).toBe(JobStatus.DEAD_LETTERED);
    expect(recovered[0].newFencingToken).toBe(2);

    const afterRecovery = await prisma.job.findUniqueOrThrow({
      where: { id: stuckJob.id },
      include: { attempts: true, dlqEntries: true },
    });
    expect(afterRecovery.attempts[0].status).toBe(AttemptStatus.TIMED_OUT);
    expect(afterRecovery.attempts[0].durationMs).not.toBeNull();
    expect(afterRecovery.dlqEntries).toHaveLength(1);

    const worker = new WorkerExecutionService({
      workerId: 'worker-invalid',
      leaseMs: 30000,
      retryBaseDelayMs: 1000,
      retryMaxDelayMs: 10000,
      jobStatusTopic: testStatusTopic,
      jobDlqTopic: testDlqTopic,
    });
    const commitInvalid = vi.fn(async () => undefined);
    await worker.handleKafkaMessage({
      topic: testReadyTopic,
      partition: 0,
      offset: '99',
      key: null,
      value: Buffer.from('not-json'),
      headers: {},
      heartbeat: async () => undefined,
      commitOffset: commitInvalid,
    });
    expect(commitInvalid).toHaveBeenCalledTimes(1);
  });
});
