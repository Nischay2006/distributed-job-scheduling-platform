import { beforeAll, describe, expect, it, vi } from 'vitest';
import type { MessagePublisher } from '../src/messaging/kafka.producer';
import type { ClaimedOutboxEvent, OutboxRepository } from '../src/outbox/outbox.repository';

process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/job_scheduler';
process.env.NODE_ENV = 'test';

let OutboxPublisherService: typeof import('../src/outbox/outbox-publisher.service').OutboxPublisherService;

beforeAll(async () => {
  const mod = await import('../src/outbox/outbox-publisher.service');
  OutboxPublisherService = mod.OutboxPublisherService;
});

function sampleEvent(id: string): ClaimedOutboxEvent {
  return {
    id,
    event_type: 'JOB_READY',
    aggregate_id: '11111111-1111-1111-1111-111111111111',
    topic: 'job.dispatch',
    partition_key: '11111111-1111-1111-1111-111111111111',
    payload: { eventId: id, eventType: 'JOB_READY' },
    correlation_id: 'corr-test',
    attempt_count: 1,
  };
}

describe('OutboxPublisherService', () => {
  it('marks event PUBLISHED only after broker ACK resolves', async () => {
    const order: string[] = [];
    const publisher: MessagePublisher = {
      connect: vi.fn(),
      disconnect: vi.fn(),
      publish: vi.fn(async () => {
        order.push('kafka_ack');
        return { partition: 0, offset: '42' };
      }),
    };

    const repo = {
      claimPendingEvents: vi.fn(async () => [sampleEvent('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')]),
      markPublished: vi.fn(async () => {
        order.push('db_published');
        return true;
      }),
      markFailed: vi.fn(async () => true),
    } as unknown as OutboxRepository;

    const service = new OutboxPublisherService(
      publisher,
      {
        publisherId: 'pub-test-1',
        batchSize: 10,
        claimLeaseMs: 30000,
        retryBaseDelayMs: 1000,
        retryMaxDelayMs: 10000,
      },
      repo,
    );

    const summary = await service.publishPendingBatch();
    expect(summary).toEqual({ claimed: 1, published: 1, failed: 0 });
    expect(order).toEqual(['kafka_ack', 'db_published']);
    expect(repo.markFailed).not.toHaveBeenCalled();
  });

  it('does not mark PUBLISHED when Kafka publish throws, and schedules retry', async () => {
    const publisher: MessagePublisher = {
      connect: vi.fn(),
      disconnect: vi.fn(),
      publish: vi.fn(async () => {
        throw new Error('Broker unavailable');
      }),
    };

    const repo = {
      claimPendingEvents: vi.fn(async () => [sampleEvent('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb')]),
      markPublished: vi.fn(async () => true),
      markFailed: vi.fn(async () => true),
    } as unknown as OutboxRepository;

    const service = new OutboxPublisherService(
      publisher,
      {
        publisherId: 'pub-test-1',
        batchSize: 10,
        claimLeaseMs: 30000,
        retryBaseDelayMs: 1000,
        retryMaxDelayMs: 10000,
      },
      repo,
    );

    const summary = await service.publishPendingBatch();
    expect(summary).toEqual({ claimed: 1, published: 0, failed: 1 });
    expect(repo.markPublished).not.toHaveBeenCalled();
    expect(repo.markFailed).toHaveBeenCalledTimes(1);
  });
});
