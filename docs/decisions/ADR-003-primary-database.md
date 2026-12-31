# ADR-003: PostgreSQL as the Primary Source of Truth

**Status:** Accepted (Day 2 HLD Baseline)  
**Date:** 2026-12-28  
**Related Docs:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/architecture/HLD.md`

---

## Context

The platform must store relational entities with strict integrity guarantees:
- Users and roles (`USER`, `ADMIN`)
- Jobs, lifecycle statuses, `next_run_at`, retry budgets, leases, and fencing tokens
- Recurring schedule rules (cron/interval + timezone)
- Immutable execution attempt logs and audit records
- Transactional outbox events awaiting publication to Kafka

It must also handle concurrent API submissions, multiple scheduler replicas racing to claim due jobs, and workers competing on expired leases — **without losing accepted jobs or allowing invalid state transitions**.

## Decision

We will use **PostgreSQL** (accessed via **Prisma**, with targeted parameterized raw SQL inside transactions where features like `SELECT ... FOR UPDATE SKIP LOCKED` are needed) as the **single durable source of truth** for all platform state.

Redis will be used strictly for ephemeral caching, rate limiting, Socket.IO pub/sub fan-out, and fast heartbeat TTL lookups — never for durable job state.

## Alternatives Considered

### Alternative 1: MongoDB (Document Database)
Flexible schema for varying JSON job payloads and easy horizontal sharding.
- **Why not chosen here:** While PostgreSQL's `JSONB` already handles flexible job payloads, job scheduling relies heavily on relational constraints (unique `(userId, idempotencyKey)`, foreign keys across schedules/jobs/attempts), multi-row ACID transactions (state change + outbox row), and mature row-level queue locking (`FOR UPDATE SKIP LOCKED`).

### Alternative 2: Redis as Primary Job Store
Store jobs, schedules, and sorted sets (`ZADD` by timestamp) directly in Redis.
- **Why not chosen here:** Redis prioritizes speed and in-memory operations over relational querying, complex filtering/pagination, rich audit history, and strict durability guarantees (risk of eviction or data loss on unpersisted crashes). Violates `AGENTS.md`.

### Alternative 3: MySQL / MariaDB
Mature relational database supporting transactions and `SKIP LOCKED` (MySQL 8+).
- **Why not chosen here:** PostgreSQL offers superior `JSONB` indexing, partial indexes (ideal for `WHERE status = 'SCHEDULED'` and `WHERE published_at IS NULL`), strong transactional DDL, and aligns directly with the project blueprint.

## Advantages

- **Strong ACID transactions:** Job updates, recurring schedule advances, attempt logs, and outbox rows commit or roll back together atomically.
- **Battle-tested concurrency primitives:** `SELECT ... FOR UPDATE SKIP LOCKED`, conditional updates, unique constraints, and optimistic/fencing token checks make multi-scheduler and multi-worker races solvable cleanly.
- **Rich querying & indexing:** Supports dashboard filtering, pagination, UTC time-range queries, and selective partial/composite indexes.
- **Flexible payload support:** `JSONB` stores typed handler payloads while keeping relational columns strongly typed and indexed.
- **Honest auditability:** Foreign keys and append-only attempt records provide complete execution history.

## Disadvantages

- **Write amplification & polling load:** Constant due-job polling, outbox polling, heartbeat updates, and attempt inserts generate steady IOPS and vacuum overhead.
- **Vertical primary bottleneck:** Single-primary writes do not scale horizontally as effortlessly as sharded NoSQL stores.
- **Connection pool pressure:** Many autoscaled workers can exhaust `max_connections` without careful pool sizing or PgBouncer.
- **Table growth:** `outbox_events` and `job_attempts` grow continuously unless retention/pruning (or future partitioning) is implemented.

## Trade-Offs

- **Correctness & durability vs. raw single-node throughput:** PostgreSQL is slightly slower per operation than in-memory Redis, and requires index/vacuum/pool discipline, in exchange for rock-solid ACID correctness, rich relational queries, and zero silent data loss on process crashes.
- **Simplicity vs. infinite write scale:** Starting with one primary PostgreSQL instance (plus Multi-AZ standby in production) introduces a potential single write bottleneck at extreme scale (tens of thousands of jobs/sec). At portfolio and realistic mid-scale targets (~100+ jobs/sec design goal), proper indexing, batching, and pooling handle the load cleanly.

## Day 5 Implementation Note

- Added the `dlq_entries` table (migration `20261231000000_add_dlq_entries`) preserving quarantined snapshots and audited manual replay metadata without deleting `job_attempts` history.
- Integrated Redis 7 (`ioredis`) strictly as an ephemeral TTL read cache (`job:status:<id>`) and short-TTL worker presence indicator (`worker:heartbeat:<workerId>`). Authoritative job leases and renewals remain enforced exclusively in PostgreSQL (`fencing_token` + `lease_owner`).
