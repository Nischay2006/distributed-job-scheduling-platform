# ADR-002: Apache Kafka for Asynchronous Event Processing

**Status:** Accepted (Day 2 HLD Baseline)  
**Date:** 2026-12-28  
**Related Docs:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/architecture/HLD.md`

---

## Context

Once the Scheduler claims a due job in PostgreSQL, the platform needs a decoupled, scalable, durable way to fan out execution work to multiple distributed workers, publish lifecycle status events (`job.status`) to real-time dashboards, and isolate poison-pill or exhausted jobs (`job.dlq`).

At the same time, the platform must support delayed and recurring jobs, cancellations, rich filtering/inspection, and safe recovery across broker outages.

## Decision

We will use **Apache Kafka** as the asynchronous event streaming and message broker layer — specifically for:
- `job.dispatch` — ready-to-run job execution events consumed by Worker consumer groups.
- `job.status` — job lifecycle transition events consumed by the API/Socket.IO layer (and future analytics/audit consumers).
- `job.dlq` — dead-letter events for exhausted or non-retryable jobs.

**Critical Constraint:** Kafka is **NOT** the delayed job scheduler. PostgreSQL stores future timestamps and determines when jobs become due; Kafka carries only events that are ready to process *now*.

## Alternatives Considered

### Alternative 1: RabbitMQ
Classic smart-broker/dumb-consumer AMQP queue with native dead-letter exchanges and per-message acknowledgments.
- **Why not chosen here:** RabbitMQ is strong for classic task queues, but Kafka better supports replayable durable event logs, multi-consumer event streaming (`job.status` consumed independently by WebSockets, auditing, or analytics), partition-based horizontal scaling, and the explicit technology stack goals of this project.

### Alternative 2: Redis Streams / BullMQ
Lightweight Redis-backed job queues widely used in Node.js applications.
- **Why not chosen here:** While fast and simple, Redis-centric queues risk treating Redis as the primary source of truth for job state, which conflicts with our durability goal (PostgreSQL as source of truth) and does not demonstrate Kafka partitioning, consumer groups, or transactional outbox integration.

### Alternative 3: PostgreSQL-Only Polling by Workers (No Message Broker)
Have every worker directly poll PostgreSQL with `FOR UPDATE SKIP LOCKED` and drop Kafka entirely.
- **Why not chosen here:** Viable at small/moderate scale, and genuinely simpler! However, direct DB polling couples workers tightly to PostgreSQL read pressure, lacks a durable replayable event log for decoupled downstream consumers (`job.status`, analytics, DLQ), and omits a core distributed messaging technology required for this architecture.

### Alternative 4: Using Kafka Delays / Consumer Sleep Loops for Scheduling
Publish future jobs immediately into Kafka and pause/sleep consumers until `scheduledAt`.
- **Why rejected:** Explicitly prohibited by `AGENTS.md`. Sleeping blocks partitions, causes consumer-group rebalances, prevents cheap job cancellation/rescheduling, and provides no ad-hoc time-range querying.

## Advantages

- **High-throughput asynchronous decoupling:** Producers (Outbox Relay) and consumers (Workers, Socket.IO) scale and deploy independently.
- **Horizontal worker parallelism:** Partitions and consumer groups divide work cleanly across multiple worker instances.
- **Replayable durable log:** Status and DLQ topics can be retained and replayed to downstream consumers without touching PostgreSQL hot paths.
- **Natural backpressure:** Workers pull batches at their own pace rather than being overwhelmed by HTTP push spikes.
- **Explicit industry relevance:** Demonstrates real-world distributed event-driven patterns alongside the transactional outbox.

## Disadvantages

- **Operational complexity:** Kafka requires more memory, tuning (partitions, retention, consumer timeouts, rebalance handling), and monitoring than a DB-only queue.
- **No native arbitrary delayed delivery:** Requires our PostgreSQL Scheduler + Outbox Relay layer to manage future timestamps.
- **Partition-count ceiling:** Worker replicas beyond the topic's partition count remain idle.
- **Ordering limits:** Ordering holds only within a single partition, not globally across a topic.
- **Manual DLQ / retry discipline:** Workers must never sleep on failed messages; retries must loop back through PostgreSQL.

## Trade-Offs

- **Architectural richness vs. minimal footprint:** Adding Kafka makes local development and production operations heavier than a PostgreSQL-only queue, in exchange for decoupled async fan-out, durable log replay, consumer-group scalability, and reduced worker polling pressure on PostgreSQL.
- **Latency vs. reliability:** Relaying from PostgreSQL outbox → Kafka adds a small scheduling-to-execution hop (milliseconds to ~1–2 seconds design target) compared to in-memory dispatch, in exchange for durability and crash safety.

## Day 5 Implementation Note

All three planned topics (`job.dispatch`, `job.status`, and `job.dlq`) are now provisioned via `ensureTopicsExist()` with `3` partitions (local `RF=1`).
- `job.status` carries `JOB_STATUS_CHANGED` events written via the transactional outbox and consumed by the API's Socket.IO bridge (`job-status-realtime` consumer group).
- `job.dlq` carries `JOB_DEAD_LETTERED` events written atomically inside PostgreSQL alongside `dlq_entries` and `jobs.status = 'DEAD_LETTERED'`.
