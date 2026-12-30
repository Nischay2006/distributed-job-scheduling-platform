# Transactional Outbox Pattern

**Document Status:** Day 4 Implementation  
**Source Code:** `backend/src/outbox/outbox.repository.ts`, `backend/src/outbox/outbox-publisher.service.ts`, `backend/src/outbox-publisher.server.ts`  
**Schema:** `outbox_events` (`backend/prisma/migrations/20261230000000_add_outbox_events/migration.sql`)

---

## 1. The Problem It Solves (Dual-Write Inconsistency)

If the Scheduler updated `jobs.status = 'QUEUED'` in PostgreSQL and then called `kafka.send(...)` as two separate operations, a crash or Kafka outage between those calls would leave the job stuck in `QUEUED` forever with no message ever published.

The **Transactional Outbox** pattern eliminates this crash window by persisting both the state change and the publication intent (`outbox_events` row) inside **one atomic PostgreSQL transaction**.

---

## 2. Outbox Publication Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Sched as Scheduler Process
    participant PG as PostgreSQL
    participant Pub as Outbox Publisher
    participant Kafka as Apache Kafka

    Sched->>PG: BEGIN TX
    Sched->>PG: UPDATE jobs SET status = 'QUEUED'
    Sched->>PG: INSERT outbox_events (status = 'PENDING')
    Sched->>PG: COMMIT TX

    loop Poll interval (OUTBOX_POLL_INTERVAL_MS)
        Pub->>PG: BEGIN TX: SELECT PENDING / due FAILED / expired PROCESSING FOR UPDATE SKIP LOCKED
        Pub->>PG: UPDATE outbox_events SET status = 'PROCESSING', claim_owner, claim_expires_at, attempt_count + 1
        Pub->>PG: COMMIT TX (release DB lock BEFORE network I/O)

        Pub->>Kafka: send(topic: job.dispatch, key: job.id, acks: -1)
        alt Broker ACKs publication
            Kafka-->>Pub: Partition + Offset ACK
            Pub->>PG: UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW() WHERE claim_owner = self
        else Broker unavailable or timeout
            Kafka-->>Pub: Error
            Pub->>PG: UPDATE outbox_events SET status = 'FAILED', last_error, next_retry_at = NOW() + backoff
        end
    end
```

---

## 3. Crash Window & Recovery Guarantees

1. **Before Kafka ACK:** If the publisher crashes while holding a `PROCESSING` claim, `claim_expires_at` expires (default `30s`) and another publisher safely reclaims and publishes the event.
2. **After Kafka ACK, before `PUBLISHED` update (the classic crash window):**
   - We **never** mark an event `PUBLISHED` before Kafka resolves with `acks: -1`.
   - If the process crashes in the tiny window *after* Kafka ACK and *before* the DB `UPDATE`, the lease expires and a publisher republishes the exact same `eventId`.
   - This produces **at-least-once delivery** — never silent loss. Workers safely deduplicate via conditional PostgreSQL state transitions (`WHERE status = 'QUEUED'`).
3. **Never hold DB transactions open during Kafka calls:** Claiming commits first, Kafka publish happens outside any DB transaction, and status update is a separate short write guarded by `claim_owner`.

---

## 4. Trade-Offs

- **Reliability vs. latency:** Polling introduces a small hop (`~1.5s` default) between `QUEUED` and Kafka publication.
- **Polling vs. CDC (Debezium):** Polling is simpler, requires no extra Debezium/Connect infrastructure, and works reliably at Day 4 scale. CDC can replace the poller later without changing the `outbox_events` contract.
- **Table growth:** Published rows accumulate until pruned (retention cleanup is a future operational task).
