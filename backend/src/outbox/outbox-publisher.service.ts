import { MessagePublisher } from '../messaging/kafka.producer';
import { metrics } from '../observability/metrics';
import { logger } from '../utils/logger';
import { computeRetryDelayMs } from '../utils/retry';
import { OutboxRepository, outboxRepository } from './outbox.repository';

export interface OutboxPublishSummary {
  claimed: number;
  published: number;
  failed: number;
}

export class OutboxPublisherService {
  constructor(
    private readonly publisher: MessagePublisher,
    private readonly options: {
      publisherId: string;
      batchSize: number;
      claimLeaseMs: number;
      retryBaseDelayMs: number;
      retryMaxDelayMs: number;
    },
    private readonly repo: OutboxRepository = outboxRepository,
  ) {}

  /**
   * Claims a batch of unpublished outbox rows, commits the claim lease,
   * publishes each to Kafka with acks=-1, and marks PUBLISHED only after ACK.
   *
   * Crash window note: if this process crashes after Kafka ACKs but before
   * markPublished commits, the claim lease expires and another publisher
   * republishes the same event. Workers handle duplicate events idempotently.
   */
  async publishPendingBatch(): Promise<OutboxPublishSummary> {
    const events = await this.repo.claimPendingEvents({
      publisherId: this.options.publisherId,
      batchSize: this.options.batchSize,
      claimLeaseMs: this.options.claimLeaseMs,
    });

    if (events.length === 0) {
      logger.debug('Outbox poll found no pending events', {
        publisherId: this.options.publisherId,
      });
      return { claimed: 0, published: 0, failed: 0 };
    }

    let published = 0;
    let failed = 0;

    for (const event of events) {
      try {
        const meta = await this.publisher.publish({
          topic: event.topic,
          key: event.partition_key,
          value: JSON.stringify(event.payload),
          headers: {
            'x-event-id': event.id,
            'x-event-type': event.event_type,
            'x-correlation-id': event.correlation_id,
          },
        });

        // Mark PUBLISHED strictly AFTER Kafka broker acknowledgment.
        const updated = await this.repo.markPublished(event.id, this.options.publisherId);
        published += 1;
        metrics.incrementCounter('outbox_events_published_total', 'Outbox events published to Kafka', {
          topic: event.topic,
          eventType: event.event_type,
        });

        logger.info('Outbox event published to Kafka', {
          publisherId: this.options.publisherId,
          eventId: event.id,
          eventType: event.event_type,
          jobId: event.aggregate_id,
          correlationId: event.correlation_id,
          topic: event.topic,
          partition: meta.partition,
          offset: meta.offset,
          markedPublished: updated,
        });
      } catch (err) {
        failed += 1;
        const message = err instanceof Error ? err.message : 'Unknown Kafka publish error';
        const delayMs = computeRetryDelayMs(
          event.attempt_count,
          this.options.retryBaseDelayMs,
          this.options.retryMaxDelayMs,
        );
        const nextRetryAt = new Date(Date.now() + delayMs);

        await this.repo.markFailed({
          id: event.id,
          publisherId: this.options.publisherId,
          errorMessage: message,
          nextRetryAt,
        });
        metrics.incrementCounter('outbox_events_failed_total', 'Outbox event publish failures', {
          topic: event.topic,
          eventType: event.event_type,
        });

        logger.error('Failed to publish outbox event; scheduled retry', {
          publisherId: this.options.publisherId,
          eventId: event.id,
          jobId: event.aggregate_id,
          correlationId: event.correlation_id,
          attemptCount: event.attempt_count,
          nextRetryAt: nextRetryAt.toISOString(),
          err: message,
        });
      }
    }

    return { claimed: events.length, published, failed };
  }
}
