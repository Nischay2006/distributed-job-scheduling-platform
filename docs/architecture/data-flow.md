# Component Interaction & Data Flow Diagrams

**Document Status:** Day 2 High-Level Design (HLD)  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/requirements.md`  
**Implementation Status:** Design documentation only — diagrams depict the target architecture to be implemented across Days 3–16.

---

## 1. Component Interaction Diagram (Inside the Modular Backend)

This diagram zooms inside our modular TypeScript codebase to show logical modules, their strict dependency direction, and which runtime process hosts each module. Notice there are **no circular dependencies**: presentation/entry modules depend on domain services, domain services depend on shared repositories/state-machine rules, and background adapters interact through PostgreSQL, Kafka, and Redis.

```mermaid
flowchart LR
    subgraph API_PROC["API Process Modules"]
        REST["REST Routes & Controllers\n(Express + Validation)"]
        AUTH["Auth & RBAC Middleware\n(USER / ADMIN / Ownership)"]
        RL["Rate Limiter\n(Redis-backed)"]
        WS["Socket.IO Gateway\n(Room-Scoped Live Push)"]
        STATUS_SUB["Status Event Consumer\n(Kafka job.status)"]
    end

    subgraph CORE["Shared Domain & Data Layer (In-Process Modules)"]
        JOB_SVC["Job Service\n(Create, Cancel, Query, Replay)"]
        SCH_SVC["Schedule Service\n(Cron / Interval Next Run)"]
        FSM["Job State Machine\n(Valid Transitions & Guards)"]
        OUTBOX_MOD["Outbox Writer\n(Same DB Tx Helper)"]
        OBS_MOD["Observability\n(JSON Logger, Correlation ID, Metrics)"]
    end

    subgraph SCHED_PROC["Scheduler & Relay Process Modules"]
        DUE_LOOP["Due-Job Scheduler Loop\n(SKIP LOCKED Claim)"]
        SWEEPER["Lease Recovery Sweeper\n(Expired RUNNING Jobs)"]
        RELAY["Outbox Relay Publisher\n(Poll & Publish Unpublished)"]
    end

    subgraph WORKER_PROC["Worker Process Modules"]
        CONSUMER["Kafka Dispatch Consumer\n(Consumer Group + Backpressure)"]
        LEASE["Lease & Heartbeat Manager\n(Acquire, Renew, Fencing Token)"]
        REGISTRY["Task Handler Registry\n(Typed Pre-Registered Handlers)"]
        RETRY["Retry & Error Classifier\n(Backoff + Jitter / DLQ)"]
    end

    subgraph INFRA["External Infrastructure"]
        PG[("PostgreSQL")]
        KAFKA["Apache Kafka"]
        REDIS[("Redis")]
    end

    REST --> RL
    REST --> AUTH
    REST --> JOB_SVC
    REST --> SCH_SVC
    RL --> REDIS

    JOB_SVC --> FSM
    JOB_SVC --> OUTBOX_MOD
    JOB_SVC --> PG
    SCH_SVC --> PG

    DUE_LOOP --> FSM
    DUE_LOOP --> OUTBOX_MOD
    DUE_LOOP --> PG

    SWEEPER --> FSM
    SWEEPER --> OUTBOX_MOD
    SWEEPER --> PG

    RELAY --> PG
    RELAY --> KAFKA

    KAFKA --> CONSUMER
    CONSUMER --> LEASE
    LEASE --> FSM
    LEASE --> PG
    CONSUMER --> REGISTRY
    REGISTRY --> RETRY
    RETRY --> FSM
    RETRY --> OUTBOX_MOD
    RETRY --> PG
    LEASE --> REDIS

    KAFKA --> STATUS_SUB
    STATUS_SUB --> WS
    WS <--> REDIS

    API_PROC -.-> OBS_MOD
    SCHED_PROC -.-> OBS_MOD
    WORKER_PROC -.-> OBS_MOD
```

### Simple Engineering Explanation
- **Shared Core Domain:** `Job State Machine`, `Outbox Writer`, and `Observability` live in one shared internal layer so **only one place** defines legal state transitions (for example, `SCHEDULED -> QUEUED` or `RUNNING -> COMPLETED`). Neither the API nor workers can invent ad-hoc status updates.
- **No Dual-Write Shortcuts:** Both the Scheduler (`DUE_LOOP`), Lease Sweeper (`SWEEPER`), and Worker outcome handler (`RETRY`/completion) always write state changes and outbox events together via `OUTBOX_MOD` inside a PostgreSQL transaction. Only the `RELAY` talks directly to Kafka as a producer.
- **Clear Separation of Concerns:** The `API_PROC` never runs long-running job handlers; the `WORKER_PROC` never exposes public human-user APIs; the `SCHED_PROC` never runs user task payloads.

---

## 2. Job Submission Flow

This sequence shows what happens when an authenticated `USER` submits an immediate, delayed, or recurring job, including rate limiting and duplicate-request idempotency handling.

```mermaid
sequenceDiagram
    autonumber
    actor User as USER (Browser)
    participant UI as React + TS Dashboard
    participant API as Express API
    participant Redis as Redis (Rate Limit / Cache)
    participant PG as PostgreSQL

    User->>UI: Fill job form (type, payload, schedule, optional idempotencyKey)
    UI->>API: POST /api/v1/jobs (JWT + payload + Idempotency-Key)
    API->>API: Verify JWT, RBAC & validate request schema
    API->>Redis: Check per-user rate limit
    alt Rate limit exceeded
        Redis-->>API: Reject
        API-->>UI: 429 Too Many Requests
    else Allowed (or graceful fallback logged)
        API->>PG: BEGIN TRANSACTION
        API->>PG: Check / insert job with unique (userId, idempotencyKey)
        alt Duplicate idempotencyKey already exists
            PG-->>API: Unique conflict / existing job row
            API->>PG: ROLLBACK / read existing job
            API-->>UI: 200 OK (existing job returned safely)
        else New job
            API->>PG: Insert job (CREATED -> SCHEDULED, nextRunAt in UTC)
            opt Recurring job
                API->>PG: Insert parent schedule rule (ACTIVE, cron/interval, timezone)
            end
            API->>PG: Insert initial audit / status outbox event (if tracked)
            API->>PG: COMMIT TRANSACTION
            API->>Redis: Invalidate user job-list cache (if cached)
            API-->>UI: 201 Created (jobId, status: SCHEDULED, correlationId)
        end
    end
    UI-->>User: Show job in dashboard as SCHEDULED
```

### Simple Engineering Explanation
- **Every accepted job is committed to PostgreSQL first.** The API does *not* publish directly to Kafka during the HTTP request. This keeps API latency low, avoids dual-write bugs if Kafka is down during submission, and ensures **immediate, delayed, and recurring jobs follow one unified scheduling path**.
- **HTTP retries are safe.** If a user's browser loses connection and retries the same `POST /api/v1/jobs` with the same `Idempotency-Key`, PostgreSQL's unique constraint returns the existing job instead of creating a duplicate.
- **Role boundary check:** Only authenticated human callers (`USER`, `ADMIN`) can hit this endpoint; `USER` owns the created job (`userId = currentUser.id`).

---

## 3. Job Scheduling and Execution Flow

This sequence follows a committed `SCHEDULED` job all the way through safe multi-scheduler claiming, Transactional Outbox publishing to Kafka, idempotent worker execution, fenced result persistence, and real-time dashboard notification.

```mermaid
sequenceDiagram
    autonumber
    participant Sched as Scheduler Loop
    participant PG as PostgreSQL
    participant Relay as Outbox Relay
    participant Kafka as Apache Kafka
    participant Worker as Distributed Worker
    participant API as API + Socket.IO
    participant UI as React Dashboard

    loop Poll interval for due jobs
        Sched->>PG: BEGIN TX: SELECT due jobs WHERE status='SCHEDULED' AND next_run_at <= now() FOR UPDATE SKIP LOCKED
        PG-->>Sched: Batch of unclaimed due jobs
        Sched->>PG: UPDATE jobs SET status='QUEUED', version=version+1
        opt Recurring schedule rule
            Sched->>PG: Advance schedule.next_run_at (UTC) & create next occurrence
        end
        Sched->>PG: INSERT outbox_event (topic: job.dispatch, correlationId, payload)
        Sched->>PG: COMMIT TX
    end

    loop Relay poll loop
        Relay->>PG: SELECT unpublished outbox_events ORDER BY created_at LIMIT N FOR UPDATE SKIP LOCKED
        Relay->>Kafka: Publish to job.dispatch (acks=all, key=partitionKey)
        Kafka-->>Relay: Broker ACK
        Relay->>PG: UPDATE outbox_events SET published_at=now()
    end

    Kafka-->>Worker: Deliver message (at-least-once)
    Worker->>PG: BEGIN TX: Claim lease WHERE status='QUEUED' (increment fencing_token)
    alt Already COMPLETED, CANCELLED, or actively leased
        PG-->>Worker: 0 rows updated
        Worker->>Kafka: Commit offset (idempotent no-op ACK)
    else Lease acquired
        Worker->>PG: INSERT job_attempt (RUNNING, workerId, fencing_token)
        Worker->>PG: COMMIT TX
        par Handler execution
            Worker->>Worker: Execute registered typed handler (with timeout)
        and Periodic heartbeat while running
            Worker->>PG: Renew lease_expires_at (if long-running)
        end
        Worker->>PG: BEGIN TX: Fenced UPDATE WHERE status='RUNNING' AND lease_owner=workerId AND fencing_token=token -> COMPLETED
        Worker->>PG: UPDATE job_attempt -> COMPLETED (sanitized summary, duration)
        Worker->>PG: INSERT outbox_event (topic: job.status)
        Worker->>PG: COMMIT TX
        Worker->>Kafka: Commit consumer offset
    end

    Relay->>Kafka: Publish job.status event
    Kafka-->>API: Consume job.status
    API->>UI: Emit Socket.IO event to authorized user/admin room
```

### Simple Engineering Explanation
1. **PostgreSQL decides *when* jobs run (`SKIP LOCKED`).** Running 2 or 3 Scheduler replicas concurrently is safe because `SKIP LOCKED` skips rows locked by another scheduler transaction.
2. **Transactional Outbox closes the crash window.** Updating `status = 'QUEUED'` and inserting the `outbox_event` happen in the *exact same* DB transaction. Even if the Scheduler crashes right after commit, the event is safely in PostgreSQL waiting for the Relay.
3. **Kafka offsets are committed *after* durable DB updates.** If a worker crashes right before committing its Kafka offset, Kafka redelivers the message later. Because PostgreSQL checks state and fencing tokens, a completed job will never be re-run blindly.
4. **Fencing tokens stop "zombie workers."** If Worker A freezes past its lease timeout and Worker B takes over with `fencing_token = 2`, Worker A's stale commit with `fencing_token = 1` matches 0 rows and is safely rejected.
5. **Note on Socket.IO broadcasts:** The API forwards `job.status` events to authorized rooms (`user:<userId>` and `role:ADMIN`). Using Redis pub/sub adapter allows all API replicas to push to the right connected browser.

---

## 4. Failure Recovery Flow

This flowchart summarizes how the platform handles the four main runtime failure paths: **duplicate delivery**, **transient/permanent execution failure**, **crashed worker / expired lease**, and **Kafka outage**.

```mermaid
flowchart TD
    START["Dispatch Event / Active Execution"] --> CHECK{"Event Type / Failure Mode?"}

    CHECK -->|"Duplicate Kafka message"| IDEM["Check job status & lease in PostgreSQL"]
    IDEM -->|"Already COMPLETED or CANCELLED"| NOOP["Log duplicate & ACK Kafka offset\n(no re-execution)"]
    IDEM -->|"Lease held by active worker"| SKIP["Skip & ACK / allow active lease to finish"]

    CHECK -->|"Worker crashes / OOM / hangs"| EXPIRE["Lease expires\n(lease_expires_at < now())"]
    EXPIRE --> SWEEP["Recovery Sweeper claims expired RUNNING job\n(increments fencing token)"]
    SWEEP --> BUDGET{"attemptCount < maxAttempts?"}

    CHECK -->|"Handler throws error or times out"| CLASS{"Retryable error?"}
    CLASS -->|"Yes (transient: 5xx, timeout)"| BUDGET
    CLASS -->|"No (permanent / poison pill)"| DLQ

    BUDGET -->|"Yes"| BACKOFF["Compute exponential backoff + jitter\nSet next_run_at in PostgreSQL"]
    BACKOFF --> RETRY_STATE["Tx: Mark attempt FAILED,\nJob -> RETRYING -> SCHEDULED"]
    RETRY_STATE --> WAIT["Wait in PostgreSQL until due\n(never sleep in Kafka consumer)"]
    WAIT --> SCHED_AGAIN["Scheduler re-claims when due"]

    BUDGET -->|"No (retries exhausted)"| DLQ["Tx: Job -> DEAD_LETTERED,\nwrite DLQ record & DLQ outbox event"]
    DLQ --> DLQ_TOPIC["Relay publishes to Kafka job.dlq"]
    DLQ_TOPIC --> MANUAL["Operator/Admin inspects root cause"]
    MANUAL --> REPLAY["Explicit audited manual replay -> SCHEDULED"]

    CHECK -->|"Kafka temporarily unreachable"| OUTBOX_HOLD["Outbox Relay keeps rows unpublished"]
    OUTBOX_HOLD --> RELAY_RETRY["Exponential backoff & alert on outbox lag"]
    RELAY_RETRY -->|"Kafka recovers"| RESUME["Relay publishes backlog\n(zero PostgreSQL jobs lost)"]
```

### Simple Engineering Explanation
- **Failures never sleep inside Kafka consumers.** Sleeping inside a consumer blocks every other healthy job sharing that partition and triggers Kafka consumer-group rebalances. Retries always go back into PostgreSQL with a future `next_run_at`.
- **Poison pills are quarantined.** A permanently failing job hits `DEAD_LETTERED` after exhausting its retry budget (or immediately on a non-retryable error) and moves to `job.dlq`, keeping healthy partitions moving.
- **Manual replay is explicit and audited.** Dead-lettered jobs never silently restart; an authorized operator moves them back to `SCHEDULED` with an audit trail.
- **Important Honesty Note:** This flow recovers cleanly from broker outages and worker crashes, *once implemented and verified* (Days 6–10 and Day 17). It guarantees **at-least-once dispatch**, not magical exactly-once side effects against external APIs.

---

## 5. Related Documents

- [HLD.md](./HLD.md) — Complete High-Level Design, component ownership, failure matrix, and deployment architecture
- [system-context.md](./system-context.md) — System context and container-level architecture diagrams
- [docs/requirements.md](../requirements.md) — Full requirement IDs and job lifecycle state machine
