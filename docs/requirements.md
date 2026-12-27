# Requirements Engineering — Distributed Job Scheduling & Execution Platform

**Document Status:** Day 1 Baseline  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`  
**Implementation Status:** Requirements only — no application functionality is implemented yet.

> **Important Note on Targets & Claims:** All numeric performance, availability, and scalability figures in this document are **initial engineering design goals**, not measured or achieved results. They will be validated and adjusted during implementation and load testing (planned Day 17).

---

## Requirement ID Conventions

To support traceability from Day 1 through testing and deployment, requirements use prefixed unique IDs:

| Prefix | Domain |
|---|---|
| `FR-XX` | Functional Requirements |
| `NFR-XX` | Non-Functional Requirements |
| `SCH-XX` | Job Scheduling Requirements |
| `EXE-XX` | Job Execution Requirements |
| `WRK-XX` | Worker Management Requirements |
| `RET-XX` | Retry, Failure & DLQ Requirements |
| `SEC-XX` | Security Requirements |
| `OBS-XX` | Monitoring & Observability Requirements |
| `AC-XX` | Acceptance Criteria |

---

## 1. Problem Statement

Modern backend systems routinely perform work that should not block synchronous HTTP requests or run on a single brittle server process — such as sending notifications, generating reports, syncing external APIs, cleaning up expired data, or running periodic maintenance tasks.

When teams rely on naive solutions (for example, in-process `setTimeout`/`node-cron`, uncoordinated background loops, or directly publishing to a message queue without database consistency), several real-world failures occur:

- **Lost jobs on crash:** In-memory timers disappear when a server restarts or deploys.
- **Duplicate execution:** Multiple API or scheduler replicas trigger the same job concurrently without safe claiming or idempotency.
- **Dual-write inconsistencies:** Saving a job in the database succeeds, but publishing to Kafka fails (or vice versa), leaving state out of sync.
- **Silent stuck jobs:** A worker crashes mid-execution and leaves a job permanently marked `RUNNING` with no lease expiration or recovery path.
- **Uncontrolled retries and poison pills:** Failing jobs loop endlessly, exhaust resources, or disappear without auditability or a Dead Letter Queue (DLQ).
- **Poor operational visibility:** Operators cannot tell which jobs are pending, delayed, retrying, dead-lettered, or why a specific execution attempt failed.

This project solves these problems by designing a **fault-tolerant, horizontally scalable, observable Distributed Job Scheduling & Execution Platform** backed by PostgreSQL as the source of truth, a dedicated scheduler + transactional outbox relay, Apache Kafka for asynchronous event dispatch, Redis for caching and coordination, distributed workers, and real-time monitoring.

---

## 2. Project Objectives

1. **Reliable scheduling & execution:** Support immediate, delayed, and recurring jobs with durable persistence in PostgreSQL and resilient worker execution.
2. **Distributed systems correctness:** Demonstrate real-world reliability patterns — transactional outbox, at-least-once delivery, idempotency, conditional state transitions, bounded retries with exponential backoff, lease/heartbeat recovery, and Dead Letter Queue (DLQ) handling.
3. **Honest delivery guarantees:** Explicitly guarantee **at-least-once dispatch with idempotent handling where implemented** rather than making unjustified claims of exactly-once execution.
4. **Horizontal scalability:** Allow API servers, schedulers, and workers to scale independently across multiple instances without corrupting job state.
5. **Operational observability:** Provide real-time UI updates (Socket.IO), structured logs, Prometheus metrics, Grafana dashboards, and audit trails for every execution attempt.
6. **Production-minded engineering:** Deliver clean modular TypeScript code, automated tests, OpenAPI/Swagger documentation, Postman collections, Docker Compose, GitHub Actions CI, Kubernetes manifests, k6 load tests, and AWS deployment readiness.
7. **Educational clarity:** Ensure every major decision, trade-off, and failure mode is documented and explainable.

---

## 3. Functional Requirements

| ID | Requirement | Primary Actor | Priority |
|---|---|---|---|
| `FR-01` | Users can register an account, authenticate, and access protected endpoints using issued credentials/tokens. | `USER`, `ADMIN` | MVP |
| `FR-02` | Authenticated users can create and submit **one-off immediate** jobs with a job type, JSON payload, optional priority, retry configuration, and optional client-supplied idempotency key. | `USER` | MVP |
| `FR-03` | Authenticated users can create **one-off delayed** jobs specifying a future execution timestamp (`scheduledAt` / `nextRunAt`). | `USER` | MVP |
| `FR-04` | Authenticated users can create **recurring** jobs using a supported schedule expression (cron or fixed interval), with start/end bounds and explicit timezone metadata. | `USER` | MVP |
| `FR-05` | Users can list, filter (by status, type, date range), sort, and paginate **their own** jobs. | `USER` | MVP |
| `FR-06` | Users can inspect detailed status, schedule configuration, and full **execution attempt history** (start/end time, duration, attempt number, worker ID, result/error summary) for their own jobs. | `USER` | MVP |
| `FR-07` | Users can cancel eligible (non-terminal, non-irreversible) jobs they own and pause/resume active recurring schedules. | `USER` | MVP |
| `FR-08` | Users can manually trigger a retry/requeue for eligible `FAILED` or `DEAD_LETTERED` jobs they own, subject to RBAC and audit logging. | `USER`, `ADMIN` | Advanced |
| `FR-09` | The platform persists jobs, schedules, execution attempts, state transitions, and outbox events durably in **PostgreSQL** as the single source of truth. | System | MVP |
| `FR-10` | The Scheduler reliably detects due jobs (`nextRunAt <= now()`), atomically transitions/claims them, and records outbox events in the same PostgreSQL transaction. | System (Scheduler) | MVP |
| `FR-11` | An Outbox Relay publishes unpublished outbox events to **Apache Kafka** and marks them published, retrying on transient broker failures. | System (Relay) | MVP |
| `FR-12` | Workers consume job dispatch events from Kafka consumer groups, verify current state and idempotency against PostgreSQL, execute registered task handlers, and persist outcomes. | `WORKER` | MVP |
| `FR-13` | Workers send periodic heartbeats/health signals and renew execution leases while running long tasks; stale/expired leases are detected and recovered. | `WORKER`, System | MVP |
| `FR-14` | Failed jobs apply a configured retry policy (bounded `maxAttempts`, exponential backoff with jitter) or transition to `DEAD_LETTERED` and publish to a DLQ topic when retries are exhausted or errors are non-retryable. | System / `WORKER` | MVP |
| `FR-15` | Admins can view platform-wide job activity, filter across users, inspect DLQ items, and monitor aggregate system analytics (queue depth, success/failure rates, latency, active workers). | `ADMIN` | Advanced |
| `FR-16` | Admins can manage user accounts and role assignments (view, suspend/reactivate, update role) and inspect active/stale worker nodes. | `ADMIN` | Advanced |
| `FR-17` | The API pushes real-time job lifecycle updates to authorized dashboard clients via **Socket.IO**, scoped by user ownership (or global for `ADMIN`). | `USER`, `ADMIN` | Advanced |
| `FR-18` | The platform exposes versioned REST endpoints documented with **Swagger/OpenAPI** and verifiable via a **Postman** collection, plus health/readiness endpoints. | All | Advanced |

---

## 4. Non-Functional Requirements

> All quantitative values below are **design goals** for the initial portfolio system, not benchmarked facts.

| ID | Category | Requirement | Initial Design Goal (Target) |
|---|---|---|---|
| `NFR-01` | Horizontal Scalability | API servers, schedulers, and workers must be stateless (externalizing durable state to PostgreSQL and shared coordination to Redis/Kafka) so replicas can be added horizontally. | Support scaling API (2+ replicas), Scheduler (2+ replicas), and Workers (3+ replicas) without duplicate-claim corruption. |
| `NFR-02` | Availability | Core job ingestion API and background execution should remain available across single-process restarts or single-worker crashes via graceful shutdown and Kubernetes probes. | API readiness recovery in < 10 s after restart; 99.5% target uptime in deployed staging environment. |
| `NFR-03` | Fault Tolerance | Crashes of a worker, scheduler, or relay process, or transient Redis/Kafka unavailability, must not silently lose accepted jobs persisted in PostgreSQL. | Zero loss of PostgreSQL-committed jobs across single worker/relay restart; automatic recovery of expired leases within 2x lease timeout. |
| `NFR-04` | Reliability | Every dispatched job must follow at-least-once delivery from Outbox/Kafka with idempotent state checks and bounded retries/DLQ handling. | 100% of terminal failures recorded with an attempt log and reason; 0 silent drops in retry/DLQ tests. |
| `NFR-05` | Data Consistency | All job creation, claiming, state transitions, and outbox inserts must use PostgreSQL ACID transactions and conditional/optimistic or row-level locking. | Strict enforcement of valid state transitions; 0 double-completed execution attempts under concurrent scheduler/worker tests. |
| `NFR-06` | Performance | API reads/writes and scheduling dispatch lag must remain responsive under concurrent load while keeping PostgreSQL indexes selective. | p95 API latency < 200 ms for job submission/reads; dispatch lag (due time → Kafka publish) p95 < 2 s at ~100 jobs/sec sustained load (to be verified with k6 on Day 17). |
| `NFR-07` | Security | Enforce authentication, RBAC, ownership checks, input validation, rate limiting, secrets via environment variables, and principle of least privilege. | Zero hardcoded secrets; OWASP-aligned validation and auth checks on 100% of protected endpoints; rate limits active on public/auth routes. |
| `NFR-08` | Observability | Every process (API, Scheduler/Relay, Worker) must emit structured JSON logs with correlation IDs and expose Prometheus-compatible `/metrics`. | End-to-end traceability by `jobId`, `attemptId`, and `correlationId`; Grafana dashboard tracking throughput, lag, error rate, and worker health. |
| `NFR-09` | Maintainability | Use strict TypeScript, clear modular boundaries (avoiding unnecessary microservices), lint/format rules, automated unit/integration tests, and up-to-date docs. | Automated CI checks (type-check, lint, unit/integration tests, Docker build) passing on `main`. |
| `NFR-10` | Graceful Degradation | If Redis is temporarily unavailable, the system must not lose durable jobs (degrade cache/rate-limit safely or fail closed where security-critical, while logging clearly). | Core PostgreSQL-backed scheduling remains intact during Redis restart. |
| `NFR-11` | Portability | Entire local stack must run reproducibly via Docker Compose, and production containers must run cleanly under Kubernetes manifests. | One-command local environment startup documented in README/docs. |
| `NFR-12` | Auditability | State changes, manual cancellations, manual retries, and admin actions must produce traceable records with actor identity and timestamp. | Full chronological attempt and transition history retained for inspection (retention policy configurable). |

---

## 5. User Roles and Permissions

The platform strictly separates **human principals** (`USER`, `ADMIN`) from **non-human automated execution principals** (`WORKER`). Workers must never share human user credentials, browser sessions, or dashboard UI access.

### Role Definitions

1. **`USER` (Human Principal)**
   - Registers and authenticates via the public auth API / dashboard.
   - Creates and submits one-off immediate, delayed, and recurring jobs.
   - Monitors **only their own** jobs, schedules, and execution history.
   - Cancels eligible jobs they own (and pauses/resumes their own recurring schedules).
   - Receives real-time status updates scoped to their own jobs.
   - Cannot view other users' jobs, manage workers, or access system-wide analytics.

2. **`ADMIN` (Human Principal)**
   - Has elevated operational access across the entire platform.
   - Monitors platform-wide job activity, queue/outbox backlog, and DLQ state.
   - Manages user accounts and role/permission assignments (cannot bypass audit logging).
   - Monitors registered workers, heartbeats, health status, and stale/offline nodes.
   - Inspects system-level execution history, logs metadata, and aggregate analytics.
   - Can cancel or manually requeue eligible jobs across tenants/users when intervening operationally (recorded in audit trail).

3. **`WORKER` (Non-Human Service / Background Process)**
   - Authenticates as a **machine identity** (e.g., dedicated service token / internal credentials configured via environment/secret management — never a human login).
   - Consumes assigned job dispatch events from Kafka consumer groups.
   - Claims execution leases against PostgreSQL and executes registered background task handlers.
   - Reports execution outcomes (`COMPLETED`, `FAILED`, or eligible retry transition) and structured summaries back to PostgreSQL.
   - Sends periodic heartbeats/health information (Redis TTL key and/or PostgreSQL status snapshot as designed in later days).
   - Has **no permission** to manage human users, browse arbitrary user job lists, or alter platform RBAC policies.

### Permission Matrix

| Action | `USER` | `ADMIN` | `WORKER` |
|---|:---:|:---:|:---:|
| Register / login as human user | Yes | Yes | No |
| Create / schedule a job | Yes (own) | Yes | No |
| View job details & execution history | Own only | All | Assigned attempt context only |
| Cancel eligible job | Own only | All | No |
| Pause / resume recurring schedule | Own only | All | No |
| Trigger manual retry / DLQ replay | Own only (eligible) | All (eligible) | No |
| Consume Kafka dispatch events & execute tasks | No | No | Yes |
| Acquire/renew execution lease & report result | No | No | Yes (assigned job) |
| Send worker heartbeat / health signal | No | No | Yes (self) |
| Inspect worker fleet status & health | No | Yes | No |
| Inspect platform-wide analytics & DLQ overview | No | Yes | No |
| Manage users and role permissions | No | Yes | No |

---

## 6. Core Platform Features

| Feature Area | Description | Related Requirements |
|---|---|---|
| **Auth & RBAC** | Account registration, login, token auth, role enforcement (`USER`, `ADMIN`), machine identity boundary for `WORKER`. | `FR-01`, `SEC-01`–`SEC-04` |
| **Job & Schedule Management** | Create, inspect, filter, paginate, cancel, pause/resume, and manually requeue one-off, delayed, and recurring jobs. | `FR-02`–`FR-08`, `SCH-01`–`SCH-08` |
| **PostgreSQL Scheduler** | Dedicated polling/claiming loop selecting due jobs safely across multiple scheduler replicas without relying on Kafka delays. | `FR-09`, `FR-10`, `SCH-05`–`SCH-06` |
| **Transactional Outbox & Kafka Pipeline** | Atomic DB state change + outbox row, asynchronous relay to Kafka topics, decoupled event streaming for dispatch and status events. | `FR-11`, `RET-08` |
| **Distributed Worker Runtime** | Stateless Node.js/TS workers consuming Kafka consumer groups, executing registered handlers, enforcing timeouts and graceful shutdown. | `FR-12`, `EXE-01`–`EXE-08` |
| **Reliability & Recovery** | Idempotency keys, conditional transitions, heartbeats/leases, expired-lease recovery, exponential backoff retries, DLQ handling. | `FR-13`, `FR-14`, `WRK-01`–`WRK-07`, `RET-01`–`RET-07` |
| **Redis Caching & Coordination** | Short-lived read caches, API rate limiting, lightweight distributed coordination/heartbeat TTLs (never durable source of truth). | `NFR-10`, `SEC-06` |
| **Real-Time Dashboard** | React + TS UI showing jobs, filters, schedules, attempt timelines, DLQ controls, and live updates over Socket.IO. | `FR-15`–`FR-17` |
| **Observability & API Contract** | Prometheus metrics, Grafana dashboards, structured JSON logs, Swagger/OpenAPI docs, Postman test collection. | `FR-18`, `OBS-01`–`OBS-07` |

---

## 7. Job Scheduling Requirements

- **`SCH-01` (Immediate Jobs):** A job submitted without a future timestamp must be marked due immediately (`nextRunAt <= now()`) so the scheduler dispatches it on the next poll cycle.
- **`SCH-02` (Delayed One-Off Jobs):** Users may schedule a job for a specific UTC timestamp (or timezone-qualified timestamp converted to UTC at write time). Past timestamps must either be rejected or explicitly treated as "run immediately" based on API contract validation.
- **`SCH-03` (Recurring Jobs):** Support cron expressions and/or fixed intervals. Every occurrence timestamp must be calculated deterministically in UTC using the schedule's explicit timezone (defaulting to `UTC`).
- **`SCH-04` (PostgreSQL as Scheduling Truth):** The scheduler must determine due jobs strictly by querying **PostgreSQL**. Kafka must **never** be used as a delayed queue via sleep loops, pause/resume hacks, or arbitrary broker timers.
- **`SCH-05` (Multi-Instance Safe Claiming):** Multiple scheduler instances running concurrently must claim due jobs atomically using PostgreSQL row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED` or equivalent transactionally safe claim semantics) so the same due occurrence is not blindly enqueued twice.
- **`SCH-06` (No Overlapping Blind Writes):** When advancing a recurring schedule to its next run time, the schedule update, job/occurrence creation, and outbox row insertion must execute inside a **single PostgreSQL transaction**.
- **`SCH-07` (Misfire Handling Policy):** When the scheduler was offline during one or more scheduled times, the system must follow a defined, documented misfire policy (initial baseline assumption: **coalesce missed runs to a single catch-up run** rather than flooding the queue with a backlog of stale occurrences; configurable per schedule as a future extension).
- **`SCH-08` (Cancellation & Pause):** Cancelling a scheduled job or pausing a recurring schedule must prevent future claims atomically; if a job was already dispatched concurrently, the worker must re-check current job status before executing side effects.

---

## 8. Job Execution Requirements

- **`EXE-01` (Registered Handler Model):** Workers execute **pre-registered, typed task handlers** (e.g., simulated webhook call, email notification stub, report aggregation, delay/flaky test task) matched by `jobType`. Arbitrary user-supplied executable code is explicitly out of scope.
- **`EXE-02` (Payload Validation & Bounds):** Job payloads must be validated against size limits (e.g., <= 64 KB initial design goal) and type-specific schemas before submission and again before execution.
- **`EXE-03` (Execution Timeouts):** Every job execution attempt must have a bounded timeout (default configurable, e.g., 30 s) so hung external calls cannot occupy worker slots indefinitely.
- **`EXE-04` (At-Least-Once Semantics):** Dispatch from PostgreSQL/Outbox through Kafka to workers provides **at-least-once delivery**. The platform does **not** claim exactly-once execution of arbitrary external side effects.
- **`EXE-05` (Idempotency Controls):** Job submission must support optional client-provided `idempotencyKey` (unique per user/scope) to prevent duplicate job creation on HTTP retries. Execution attempts must enforce conditional state transitions and unique attempt identifiers so redelivered Kafka messages do not re-run already-`COMPLETED` or `CANCELLED` jobs.
- **`EXE-06` (Execution Attempt Records):** Every execution try creates an immutable/auditable attempt record storing `attemptNumber`, `workerId`, `startedAt`, `finishedAt`, `status`, `errorCode`/`errorMessage` (sanitized), and optional result metadata.
- **`EXE-07` (Graceful Shutdown):** On `SIGTERM`/`SIGINT`, a worker must stop polling new Kafka messages, allow in-flight jobs a configurable drain window to finish (and commit DB state + Kafka offsets), and cleanly release/expire leases for unfinished work.
- **`EXE-08` (Result Size Bounds):** Stored execution results and error summaries must be bounded and redacted of secrets/credentials before persisting to PostgreSQL or emitting via Socket.IO/logs.

---

## 9. Job Lifecycle and Status Transitions

> **Design Distinction (Job Execution vs. Recurring Schedule):**
> Each row in the job lifecycle below represents a **single executable job occurrence**. A **recurring schedule** is a separate parent rule (with schedule states such as `ACTIVE`, `PAUSED`, `COMPLETED`, `CANCELLED`) that generates or schedules executable job occurrences. This keeps the execution state machine clean and avoids ambiguity (e.g., a recurring rule should not bounce between `COMPLETED` and `RUNNING` as a single job row).

### State Diagram

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> SCHEDULED: Schedule persisted / due time set
    CREATED --> CANCELLED: Cancelled before scheduling

    SCHEDULED --> QUEUED: Claimed by scheduler + Outbox event written
    SCHEDULED --> CANCELLED: Cancelled before dispatch

    QUEUED --> RUNNING: Worker claims execution lease
    QUEUED --> CANCELLED: Cancelled before worker starts
    QUEUED --> FAILED: Non-retryable dispatch/validation error

    RUNNING --> COMPLETED: Handler succeeds
    RUNNING --> RETRYING: Transient failure & attempts remaining
    RUNNING --> FAILED: Failure awaiting policy evaluation or terminal failure
    RUNNING --> DEAD_LETTERED: Non-retryable failure / poison pill / retries exhausted
    RUNNING --> CANCELLED: Cooperative cancellation honored

    RETRYING --> SCHEDULED: Backoff nextRunAt set
    RETRYING --> QUEUED: Immediate retry enqueued via Outbox
    RETRYING --> CANCELLED: Cancelled during backoff

    FAILED --> RETRYING: Eligible retry policy triggered
    FAILED --> DEAD_LETTERED: Retries exhausted / unrecoverable
    FAILED --> SCHEDULED: Manual requeue / replay

    DEAD_LETTERED --> SCHEDULED: Explicit manual replay (audited)

    COMPLETED --> [*]
    CANCELLED --> [*]
```

### State Definitions

| State | Meaning | Terminal? | Typical Actor |
|---|---|:---:|---|
| `CREATED` | Job request validated and persisted in PostgreSQL, before initial scheduling metadata/dispatch readiness is finalized (may happen atomically within creation). | No | API |
| `SCHEDULED` | Job has a valid `nextRunAt` timestamp and is waiting in PostgreSQL for the scheduler to claim it when due. | No | API / Scheduler / Admin (replay) |
| `QUEUED` | Scheduler atomically claimed the due job and wrote an outbox dispatch event to be published (or already published) to Kafka. | No | Scheduler / Outbox Relay |
| `RUNNING` | A worker successfully claimed an execution lease and is actively executing the registered handler. | No | `WORKER` |
| `COMPLETED` | Execution attempt finished successfully; outcome persisted. | **Yes** | `WORKER` |
| `FAILED` | An attempt failed with an error; represents either a terminal unretried failure or a transient intermediate state before retry/DLQ routing. | Conditional (if not requeued) | `WORKER` / Recovery Sweeper |
| `RETRYING` | A failed job has been accepted for another attempt and is awaiting backoff completion (`nextRunAt`) or re-enqueue. | No | `WORKER` / Recovery Sweeper |
| `CANCELLED` | Job was explicitly cancelled before completion; workers must not start new attempts or finalize it as `COMPLETED`. | **Yes** | `USER` / `ADMIN` |
| `DEAD_LETTERED` | Job exhausted all retry attempts or hit a permanent/poison-pill error and was routed to the DLQ for inspection and optional manual replay. | Semi-terminal (manual replay only) | `WORKER` / System |

### Valid State Transitions & Concurrency Protection

| From | To | Trigger / Actor | Guard / Precondition | Atomic DB / Concurrency Protection |
|---|---|---|---|---|
| *(new)* | `CREATED` | API job submission | Valid payload, auth, quota check | Unique constraint on `(userId, idempotencyKey)` when provided; single transaction. |
| `CREATED` | `SCHEDULED` | API (same tx) or Scheduler | Valid `nextRunAt` / schedule metadata | Same PostgreSQL transaction as creation (or `WHERE status = 'CREATED'`). |
| `CREATED` | `CANCELLED` | `USER` / `ADMIN` | Caller owns job (or is `ADMIN`) | Conditional update `WHERE status = 'CREATED'`. |
| `SCHEDULED` | `QUEUED` | Scheduler | `nextRunAt <= now()` | **`SELECT ... FOR UPDATE SKIP LOCKED`** + update status + insert **outbox event** in one transaction. |
| `SCHEDULED` | `CANCELLED` | `USER` / `ADMIN` | Caller owns job (or is `ADMIN`) | Conditional update `WHERE status = 'SCHEDULED'` (prevents racing with scheduler claim). |
| `QUEUED` | `RUNNING` | `WORKER` | Worker received Kafka dispatch event; job not cancelled/completed | Conditional update `WHERE status = 'QUEUED'` (or expired `RUNNING` lease check) + assign `leaseOwner`, `leaseExpiresAt`, **increment `version`/fencing token**, insert attempt row in one transaction. |
| `QUEUED` | `CANCELLED` | `USER` / `ADMIN` | Caller owns job (or is `ADMIN`) | Conditional update `WHERE status = 'QUEUED'`. Worker sees status != `QUEUED` and skips execution (no-op ACK). |
| `QUEUED` | `FAILED` | Relay / `WORKER` | Unrecoverable dispatch/schema validation error | Conditional update `WHERE status = 'QUEUED'` + attempt/error record + outbox status event. |
| `RUNNING` | `COMPLETED` | `WORKER` | Handler succeeded before cancellation/lease takeover | **Fenced conditional update:** `WHERE status = 'RUNNING' AND leaseOwner = :workerId AND fencingToken = :token` + update attempt row + outbox status event in one transaction. |
| `RUNNING` | `RETRYING` | `WORKER` / Recovery Sweeper | Retryable error or expired lease, AND `attemptCount < maxAttempts` | Fenced update (`WHERE status = 'RUNNING' AND (leaseOwner = :workerId OR leaseExpiresAt < now())`) + compute backoff `nextRunAt` + close attempt row. |
| `RUNNING` | `FAILED` | `WORKER` / Recovery Sweeper | Failure recorded for policy evaluation or manual inspection | Fenced update + record attempt error details in one transaction. |
| `RUNNING` | `DEAD_LETTERED` | `WORKER` / Recovery Sweeper | Non-retryable error, poison pill, or `attemptCount >= maxAttempts` | Fenced update + insert DLQ record & DLQ outbox event in one transaction. |
| `RUNNING` | `CANCELLED` | `USER` / `ADMIN` (request) + `WORKER` (honor) | Cooperative cancel flag checked by worker | Conditional update or `cancelRequested = true` flag; worker respects cancellation rather than overwriting with `COMPLETED` if already cancelled. |
| `RETRYING` | `SCHEDULED` | `WORKER` / Recovery Sweeper | Backoff delay `nextRunAt > now()` computed | Same transaction as transition to `RETRYING`, or conditional update `WHERE status = 'RETRYING'`. |
| `RETRYING` | `QUEUED` | Scheduler / Immediate Retry | Backoff elapsed (`nextRunAt <= now()`) | Same safe claim pattern (`FOR UPDATE SKIP LOCKED`) + outbox event in one transaction. |
| `RETRYING` | `CANCELLED` | `USER` / `ADMIN` | Caller owns job (or is `ADMIN`) | Conditional update `WHERE status = 'RETRYING'`. |
| `FAILED` | `RETRYING` | Retry policy evaluator | Eligible retryable error & `attemptCount < maxAttempts` | Conditional update `WHERE status = 'FAILED'`. |
| `FAILED` | `DEAD_LETTERED` | Retry policy evaluator | Non-retryable or retries exhausted | Conditional update `WHERE status = 'FAILED'` + DLQ outbox event in one transaction. |
| `FAILED` | `SCHEDULED` | `USER` / `ADMIN` (manual requeue) | Explicit audited replay request | Conditional update `WHERE status = 'FAILED'` + reset/override attempt budget policy + audit log. |
| `DEAD_LETTERED` | `SCHEDULED` | `USER` / `ADMIN` (manual replay) | Explicit audited replay request | Conditional update `WHERE status = 'DEAD_LETTERED'` + audit log + explicit `replayOf` metadata (never silent). |

### Why Transitions Are NOT Interchangeable (Explicitly Disallowed)

- **`COMPLETED -> RUNNING` / `COMPLETED -> FAILED`:** Forbidden. Once a job is completed, a late duplicate Kafka delivery must be safely acknowledged and ignored (idempotent no-op).
- **`CANCELLED -> RUNNING` / `CANCELLED -> COMPLETED`:** Forbidden. A worker holding a stale message or slow task must not overwrite a cancellation; fencing tokens and conditional `WHERE` checks enforce this.
- **`DEAD_LETTERED -> RUNNING` (direct):** Forbidden. Dead-lettered jobs must be inspected and explicitly replayed back to `SCHEDULED` with an audit entry so broken payloads do not silently resume looping.
- **`SCHEDULED -> COMPLETED` (direct):** Forbidden. Every completion must flow through an auditable execution attempt (`QUEUED -> RUNNING -> COMPLETED`).
- **Stale worker finalizing after lease expiry:** If Worker A stalls, its lease expires, and Worker B reclaims the job (with a higher fencing token / attempt number), Worker A's eventual write **must fail** because its `leaseOwner`/`fencingToken` no longer matches PostgreSQL.

---

## 10. Worker Management Requirements

- **`WRK-01` (Worker Identity):** Every worker process starts with a unique, non-human `workerId` (e.g., hostname + UUID) and machine credentials.
- **`WRK-02` (Registration & Capabilities):** Workers declare their supported `jobType` handlers and max concurrency slot count on startup.
- **`WRK-03` (Heartbeats & Health):** Workers emit periodic heartbeats (initial design goal: every 10–15 s) updating liveness metadata (via Redis TTL for fast reads and/or PostgreSQL snapshots for admin audit/durability).
- **`WRK-04` (Lease Renewal):** For jobs running longer than a short window, workers periodically extend `leaseExpiresAt` in PostgreSQL while healthy.
- **`WRK-05` (Dead Worker Recovery):** A recovery sweeper detects jobs stuck in `RUNNING` whose `leaseExpiresAt < now()` (worker crashed, OOM-killed, or network-partitioned) and transitions them to `RETRYING` (if attempts remain) or `DEAD_LETTERED` (if exhausted).
- **`WRK-06` (Concurrency Control):** Each worker enforces a configurable maximum concurrent job execution limit to protect CPU, memory, and DB connection pools, using backpressure on Kafka consumption rather than unbounded in-memory queues.
- **`WRK-07` (Admin Visibility):** `ADMIN` users can view active, draining, and offline/stale workers, last heartbeat timestamp, in-flight job count, and recent error rates.

---

## 11. Retry and Failure Handling

- **`RET-01` (Error Classification):** Failures must be classified as **retryable / transient** (network timeout, HTTP 502/503/429, temporary DB deadlock) vs **non-retryable / permanent** (invalid payload schema, unknown `jobType`, HTTP 400/404 validation error).
- **`RET-02` (Bounded Retry Policy):** Every job has a finite `maxAttempts` (default design goal: 3–5 attempts; capped at a platform maximum such as 10) to prevent infinite retry storms.
- **`RET-03` (Exponential Backoff with Jitter):** Retry delays grow exponentially (e.g., `baseDelay * 2^(attempt - 1)`, capped at `maxDelay`) plus random jitter to prevent **thundering herds** when an external service recovers.
- **`RET-04` (PostgreSQL-Driven Backoff Scheduling):** Delayed retries set `nextRunAt` in PostgreSQL and return to `SCHEDULED`/`RETRYING` — they do **not** sleep inside Kafka consumers (which would block partition processing and trigger consumer group rebalances).
- **`RET-05` (Poison-Pill Isolation):** Malformed messages or repeatedly crashing payloads must be caught, counted, and routed to the DLQ without blocking healthy jobs on the same Kafka partition.
- **`RET-06` (Dead Letter Queue):** Exhausted or non-retryable jobs transition to `DEAD_LETTERED`, write a DLQ persistence record in PostgreSQL, and emit a message to a dedicated Kafka DLQ topic for alerting/downstream tooling.
- **`RET-07` (Manual DLQ Replay):** Authorized users (`ADMIN`, or `USER` for own jobs if permitted) can replay a `DEAD_LETTERED` job after fixing the root cause; replay writes an audit entry and moves the job back to `SCHEDULED`.
- **`RET-08` (Outbox Relay Failure Handling):** If Kafka is unreachable, the Outbox Relay leaves rows unpublished, backs off, increments a retry counter/metric, and resumes automatically when Kafka recovers — ensuring zero dual-write loss.

---

## 12. Security Requirements

- **`SEC-01` (Password Hashing):** Human passwords must be hashed using a modern slow hashing algorithm (e.g., Argon2id or bcrypt with strong cost factor). Plaintext passwords must never be logged or returned.
- **`SEC-02` (Authentication):** Human API endpoints and Socket.IO connections require valid signed tokens (e.g., short-lived JWT access tokens). Token secrets must come strictly from environment variables.
- **`SEC-03` (Authorization & Ownership Checks):** Every protected endpoint must enforce **both** RBAC role checks (`USER`/`ADMIN`) and **resource ownership** (`job.userId === currentUser.id` unless `ADMIN`), preventing Insecure Direct Object Reference (IDOR) vulnerabilities.
- **`SEC-04` (Worker Service Authentication):** Worker-to-internal-control-plane communication (if exposed via HTTP) and Kafka access must use dedicated non-human credentials, isolated from human auth flows.
- **`SEC-05` (Input Validation & Output Safety):** All request payloads, query filters, cron expressions, and IDs must be strictly validated server-side (schema validation + parameterized Prisma queries to prevent SQL injection).
- **`SEC-06` (Rate Limiting):** Apply Redis-backed rate limiting (with safe fallback behavior) to authentication and job-submission endpoints to mitigate abuse and accidental floods.
- **`SEC-07` (Secrets Management):** Zero hardcoded credentials, API keys, or `.env` files in Git. Provide a safe `.env.example` template only.
- **`SEC-08` (Sensitive Data Redaction):** Logs, API error responses, execution summaries, and Socket.IO broadcasts must redact credentials, tokens, stack traces (in production), and sensitive payload fields.
- **`SEC-09` (Transport & Container Hardening):** Deployed environments must enforce HTTPS/TLS, CORS allowlists, security headers (e.g., Helmet), and non-root container users.

---

## 13. Scalability and Reliability Requirements

To satisfy `NFR-01` through `NFR-06`, the architecture must support the following scaling strategies:

- **Stateless API Tier:** Horizontal replicas sit behind a load balancer; no in-memory session or job state is stored in API instances.
- **Socket.IO Multi-Instance Readiness:** Use Redis pub/sub adapter when running multiple API/WebSocket replicas so job status events reach clients regardless of which replica holds their socket.
- **Multi-Instance Scheduler Safety:** Multiple scheduler replicas run concurrently using PostgreSQL `FOR UPDATE SKIP LOCKED` claims so throughput scales while preventing duplicate claims.
- **Kafka Partitioning & Consumer Groups:** Dispatch topics use multiple partitions (partition key strategy documented during implementation, e.g., `jobId` for distribution or `userId`/`queue` where ordering or fairness matters) so workers scale horizontally within a consumer group.
- **Database Performance:** Plan composite indexes tailored to scheduler polling (`(status, nextRunAt)`), user listing (`(userId, createdAt)`), outbox relay (`(publishedAt, createdAt)`), and lease recovery (`(status, leaseExpiresAt)`), plus bounded connection pools.
- **Redis Degradation:** Redis accelerates reads, rate limits, and live heartbeat lookups, but PostgreSQL remains authoritative; losing Redis must not corrupt or drop committed jobs.
- **Backpressure & Overload Control:** API rate limits and worker concurrency caps protect downstream systems from cascading failures during traffic spikes.

---

## 14. Monitoring and Observability Requirements

- **`OBS-01` (Structured Logging):** Emit JSON logs with `timestamp`, `level`, `service`, `message`, and contextual fields (`requestId`, `correlationId`, `jobId`, `attemptId`, `workerId`, `outboxEventId`).
- **`OBS-02` (Prometheus Metrics — API):** Request count, latency histograms by route/status, active Socket.IO connections, rate-limit rejections.
- **`OBS-03` (Prometheus Metrics — Scheduler & Outbox):** Jobs claimed/sec, scheduling lag (`now - nextRunAt`), unpublished outbox backlog count, oldest unpublished outbox age, relay publish failures.
- **`OBS-04` (Prometheus Metrics — Workers & Jobs):** Jobs started/completed/failed/retried/dead-lettered counters by `jobType`, execution duration histograms, active worker count, in-flight slots used, expired leases recovered.
- **`OBS-05` (Grafana Dashboards):** Operational dashboard visualizing API latency/errors, job throughput, retry/DLQ rates, outbox lag, Kafka consumer lag (where exported), and worker fleet health.
- **`OBS-06` (Health & Readiness Probes):** Each process exposes liveness (`/healthz` or `/health`) and readiness (`/readyz`) checks reflecting required dependencies (PostgreSQL for all core services; Kafka connectivity for relay/workers).
- **`OBS-07` (Correlation Across Async Boundaries):** Propagate `correlationId` from the incoming HTTP request through the PostgreSQL outbox row, Kafka message headers, worker logs, and Socket.IO event.

---

## 15. Engineering Challenges

| Challenge | Why It Happens in Distributed Systems | Planned Mitigation | Key Trade-off |
|---|---|---|---|
| **Dual-Write Problem** | Writing to PostgreSQL and publishing to Kafka are two separate network calls; crashing between them leaves inconsistent state. | **Transactional Outbox** pattern: persist state + event in one DB transaction; async relay publishes to Kafka. | Slightly higher write amplification and small publish lag (ms–s) in exchange for durability. |
| **Duplicate Delivery** | Kafka, relay retries, or worker crashes before offset commit deliver the same message more than once. | **At-least-once + idempotency:** unique idempotency keys, conditional state updates, fencing tokens, attempt records. | External non-idempotent side effects still require consumer-side idempotency contracts. |
| **Concurrent Claim Races** | Two schedulers poll the same due job, or two workers race on an expired lease. | PostgreSQL `FOR UPDATE SKIP LOCKED`, conditional `WHERE status = ...` updates, monotonic fencing tokens. | Extra DB round-trip/locking discipline vs. simpler (but unsafe) memory queues. |
| **Zombie Workers & Split-Brain** | A worker pauses (GC/network hiccup), its lease expires, another worker runs the job, then the first worker wakes up and tries to commit `COMPLETED`. | Lease owner + fencing token verified on every terminal DB write; heartbeats renew active leases. | Must tune lease duration carefully (too short = false recoveries; too long = slow crash recovery). |
| **Kafka Rebalances & Backoff** | Sleeping inside a Kafka consumer to delay retries blocks the partition and trips `max.poll.interval.ms`. | Never sleep in Kafka consumers; schedule retries back in PostgreSQL using `nextRunAt`. | Polling overhead in PostgreSQL, offset by proper partial indexes. |
| **Poison-Pill Jobs** | A bad payload deterministically crashes a worker on every delivery. | Bounded retries, error classification, schema validation, Dead Letter Queue isolation. | Requires human/operator workflow to inspect and replay DLQ items. |
| **Noisy Neighbors / Hot Keys** | One user submits thousands of jobs or chooses a hot partition key, starving others. | Per-user rate limiting, bounded retries, careful Kafka partition key selection, worker concurrency limits. | Fair-queuing adds complexity; MVP uses rate limits + balanced partitioning. |
| **Clock Skew & DST** | Servers have slightly different wall clocks; recurring cron jobs cross Daylight Saving Time boundaries. | Persist all timestamps in UTC, use PostgreSQL DB clock (`now()`) for due-job comparisons, store explicit IANA timezone on recurring schedules. | DST ambiguous/skipped times still require a documented rule (e.g., library default behavior). |
| **Async Observability Gap** | HTTP request finishes in 20 ms while the job executes seconds later on a different process. | Propagate `correlationId` via DB + Kafka headers + structured logs + Socket.IO. | Extra metadata plumbing across layers. |

---

## 16. Acceptance Criteria

### A. Day 1 Requirements Engineering Acceptance Criteria (Current Day)

| ID | Criterion | Verification Method |
|---|---|---|
| `AC-01` | `docs/requirements.md` covers all 16 required sections with unique traceable IDs (`FR-XX`, `NFR-XX`, etc.). | Document inspection |
| `AC-02` | Job lifecycle defines all 9 required states, valid transitions, atomic/concurrency protections, and disallowed transitions. | Document inspection |
| `AC-03` | Roles `USER`, `ADMIN`, and `WORKER` are documented with a permission matrix clearly distinguishing human users from worker processes. | Document inspection |
| `AC-04` | Non-functional requirements include measurable initial targets clearly labeled as **design goals**, not achieved results. | Document inspection |
| `AC-05` | `docs/glossary.md` accurately defines all 17 required distributed systems terms in beginner-friendly language. | Document inspection |
| `AC-06` | `docs/project-scope.md` separates Core MVP, Advanced, Future, and Explicitly Excluded features without contradicting `PROJECT_BLUEPRINT.md`. | Document inspection |
| `AC-07` | Zero application code, npm packages, DB schemas, Kafka/Redis/Docker configs, or permanent spec edits were introduced today. | Workspace inspection |

### B. Platform-Level Acceptance Criteria (To Be Verified in Later Days)

| ID | Criterion | Target Phase |
|---|---|---|
| `AC-08` | Creating an immediate, delayed, or recurring job persists atomically in PostgreSQL and rejects duplicate `idempotencyKey` submissions. | Days 4–5 |
| `AC-09` | Running 2+ scheduler instances concurrently does not double-claim the same due job occurrence. | Day 6 |
| `AC-10` | Killing Kafka temporarily during job scheduling loses zero jobs; the Outbox Relay delivers them once Kafka recovers. | Day 7 |
| `AC-11` | Killing a worker mid-job results in automatic lease expiration recovery, retry with backoff, or DLQ routing once `maxAttempts` is reached. | Days 9–10 |
| `AC-12` | Automated tests, OpenAPI docs, Docker Compose, observability dashboards, k6 load tests, and CI checks verify implemented capabilities honestly. | Days 15–20 |

---

## 17. Unresolved Assumptions & Decisions Deferred to Later Days

1. **Authentication strategy details:** JWT access tokens (with optional refresh tokens) are assumed for MVP; exact expiry times, refresh rotation, and Socket.IO token handshake flow will be finalized during API implementation.
2. **Recurring schedule misfire & DST handling:** Baseline assumption is UTC storage with explicit IANA timezone and **coalesced single catch-up run** on missed schedules. Edge cases during DST spring-forward/fall-back will be finalized on Day 5.
3. **Kafka topic & partition strategy:** Exact topic names (e.g., `job.dispatch`, `job.status`, `job.dlq`), partition counts, and partition key choice (`jobId` vs `userId`) will be decided during Day 7.
4. **Lease duration & heartbeat interval:** Baseline assumption is 10–15 s heartbeat interval and 30–60 s initial lease duration; final tuning depends on task handler duration and Day 17 load testing.
5. **Data retention policy:** Retention windows for completed jobs, execution attempt logs, and published outbox rows (e.g., periodic cleanup/pruning) will be defined when database schema and operations are finalized.
6. **Exact `USER` DLQ replay scope:** Whether regular `USER`s may replay their own `DEAD_LETTERED` jobs (vs `ADMIN`-only replay) will be confirmed before Day 14 dashboard controls.
7. **Deployment target & AWS services:** Specific AWS services (e.g., ECS/EKS, RDS, ElastiCache, MSK vs self-hosted) and budget limits will be confirmed before Day 20.
