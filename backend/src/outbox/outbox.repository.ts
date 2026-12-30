import { OutboxEventStatus, Prisma } from '@prisma/client';
import { prisma } from '../db/prisma';

export interface ClaimedOutboxEvent {
  id: string;
  event_type: string;
  aggregate_id: string;
  topic: string;
  partition_key: string;
  payload: Prisma.JsonValue;
  correlation_id: string;
  attempt_count: number;
}

export class OutboxRepository {
  /**
   * Claims unpublished outbox rows using FOR UPDATE SKIP LOCKED and assigns a short lease.
   * The DB transaction commits BEFORE Kafka network I/O begins.
   * Also reclaims PROCESSING rows whose lease expired after a publisher crash.
   */
  async claimPendingEvents(params: {
    publisherId: string;
    batchSize: number;
    claimLeaseMs: number;
  }): Promise<ClaimedOutboxEvent[]> {
    const claimExpiresAt = new Date(Date.now() + params.claimLeaseMs);

    return prisma.$transaction(async (tx) => {
      const candidates = await tx.$queryRaw<Array<{ id: string }>>`
        SELECT id
        FROM "outbox_events"
        WHERE (
          status IN ('PENDING'::"outbox_event_status", 'FAILED'::"outbox_event_status")
          AND (next_retry_at IS NULL OR next_retry_at <= NOW())
        ) OR (
          status = 'PROCESSING'::"outbox_event_status"
          AND claim_expires_at IS NOT NULL
          AND claim_expires_at <= NOW()
        )
        ORDER BY created_at ASC
        LIMIT ${params.batchSize}
        FOR UPDATE SKIP LOCKED
      `;

      if (candidates.length === 0) {
        return [];
      }

      const ids = candidates.map((row) => row.id);
      const claimed: ClaimedOutboxEvent[] = [];

      for (const id of ids) {
        const rows = await tx.$queryRaw<ClaimedOutboxEvent[]>`
          UPDATE "outbox_events"
          SET status = 'PROCESSING'::"outbox_event_status",
              claim_owner = ${params.publisherId},
              claim_expires_at = ${claimExpiresAt},
              attempt_count = attempt_count + 1,
              updated_at = NOW()
          WHERE id = ${id}::uuid
          RETURNING id, event_type, aggregate_id, topic, partition_key, payload, correlation_id, attempt_count
        `;
        if (rows[0]) {
          claimed.push(rows[0]);
        }
      }

      return claimed;
    });
  }

  /**
   * Marks an event as PUBLISHED strictly after Kafka acknowledges receipt.
   * Guarded by claim_owner so a stale publisher cannot overwrite a newer state.
   */
  async markPublished(id: string, publisherId: string): Promise<boolean> {
    const result = await prisma.outboxEvent.updateMany({
      where: {
        id,
        status: OutboxEventStatus.PROCESSING,
        claimOwner: publisherId,
      },
      data: {
        status: OutboxEventStatus.PUBLISHED,
        publishedAt: new Date(),
        claimOwner: null,
        claimExpiresAt: null,
        nextRetryAt: null,
        lastError: null,
      },
    });
    return result.count === 1;
  }

  async markFailed(params: {
    id: string;
    publisherId: string;
    errorMessage: string;
    nextRetryAt: Date;
  }): Promise<boolean> {
    const result = await prisma.outboxEvent.updateMany({
      where: {
        id: params.id,
        status: OutboxEventStatus.PROCESSING,
        claimOwner: params.publisherId,
      },
      data: {
        status: OutboxEventStatus.FAILED,
        lastError: params.errorMessage.slice(0, 1000),
        claimOwner: null,
        claimExpiresAt: null,
        nextRetryAt: params.nextRetryAt,
      },
    });
    return result.count === 1;
  }
}

export const outboxRepository = new OutboxRepository();
