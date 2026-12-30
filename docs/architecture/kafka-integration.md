# Apache Kafka Integration

**Document Status:** Day 4 Implementation  
**Local Broker Image:** `apache/kafka:3.9.0` (single-node KRaft mode — no ZooKeeper)  
**Client Library:** `kafkajs` (`^2.2.4`, pure JS/TS — no native build dependencies on Windows)  
**Source Code:** `backend/src/messaging/` (`events.ts`, `kafka.client.ts`, `kafka.admin.ts`, `kafka.producer.ts`, `kafka.consumer.ts`)

---

## 1. Topics, Partitions & Consumer Groups

| Topic Env Var | Default Name | Default Partitions | Replication Factor (Local) | Key | Consumer Group | Purpose |
|---|---|:---:|:---:|---|---|---|
| `KAFKA_JOB_READY_TOPIC` | `job.dispatch` | `3` | `1` | `job.id` | `job-execution-workers` | Ready-to-execute job events (`JOB_READY`) |

*(Note: Local replication factor `1` is for single-broker Docker dev only and provides zero broker failover. Production requires replication factor ≥ 3 across Multi-AZ brokers. Topics `job.status` and `job.dlq` are reserved for Day 5.)*

### Partitioning Strategy & Trade-Offs
- **Message key = `job.id`:** All events belonging to the same job route to the **same partition**, preserving per-job event ordering while spreading different jobs evenly across all partitions.
- **Avoided `userId` as key:** Using `userId` risks hot partitions if one user submits a burst of jobs, starving workers assigned to that partition.
- **Parallelism ceiling:** With `3` partitions, up to `3` worker instances in consumer group `job-execution-workers` execute partitions concurrently. Adding a 4th worker leaves it idle unless partition count increases.

### Dual Listeners in Docker Compose
- **Internal container listener:** `PLAINTEXT://kafka:29092` (used by `outbox-publisher` and `worker` containers).
- **Host listener:** `PLAINTEXT_HOST://localhost:9092` (used when running Node processes or integration tests directly from the host terminal).

---

## 2. Producer-Consumer Interaction Diagram

```mermaid
flowchart LR
    PUB["Outbox Publisher\n(kafkajs Producer\nidempotent: true, acks: -1)"] -->|"Topic: job.dispatch\nKey: job.id\nHeaders: eventId, eventType, correlationId"| BROKER

    subgraph BROKER["Apache Kafka 3.9.0 (KRaft)"]
        P0["Partition 0"]
        P1["Partition 1"]
        P2["Partition 2"]
    end

    subgraph GROUP["Consumer Group: job-execution-workers (autoCommit: false)"]
        W1["Worker 1"]
        W2["Worker 2"]
        W3["Worker 3"]
    end

    P0 --> W1
    P1 --> W2
    P2 --> W3

    W1 -->|"Manual offset commit\nAFTER durable DB claim/skip"| BROKER
```

---

## 3. Event Contract (`JOB_READY` v1)

Validated strictly with Zod (`backend/src/messaging/events.ts`) before workers ever query PostgreSQL:

```json
{
  "eventId": "uuid",
  "eventType": "JOB_READY",
  "jobId": "uuid",
  "jobType": "report.generate",
  "correlationId": "uuid",
  "scheduledAt": "2026-12-30T11:00:00.000Z",
  "occurredAt": "2026-12-30T11:00:01.000Z",
  "version": 1
}
```

Kafka headers mirror `x-event-id`, `x-event-type`, and `x-correlation-id` for tracing without parsing the body.

---

## 4. Producer & Consumer Reliability Rules

- **Kafka is NOT a delayed scheduler:** Only ready-to-run jobs are published to `job.dispatch`.
- **Producer reliability:** `idempotent: true` + `acks: -1` ensures full ISR acknowledgment before the outbox row is marked `PUBLISHED`.
- **Auto-topic creation disabled:** `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` in Compose; `ensureTopicsExist()` provisions topics explicitly with intended partition counts.
- **No auto-commit on consumers:** `autoCommit: false` with `BigInt` offset increments ensures offsets are committed strictly **after** a durable PostgreSQL claim or idempotent skip decision.
- **Consumer group bootstrap:** Subscribes with `fromBeginning: true` so a brand-new consumer group never misses events published before its first startup. Once offsets are committed, Kafka resumes from the committed offset.
- **Honesty boundary:** Kafka acknowledgment means the broker persisted the event — **never** that the job succeeded.
