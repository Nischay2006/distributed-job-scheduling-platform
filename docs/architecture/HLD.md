# High-Level Design (HLD) — Distributed Job Scheduling & Execution Platform

**Document Status:** Day 2 High-Level Design Baseline  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/requirements.md`, `docs/glossary.md`, `docs/project-scope.md`  
**Implementation Status:** Architecture documentation only — no backend, frontend, database schema, container, or cloud resources have been created yet.

---

## Documentation Map

- **[system-context.md](./system-context.md)** — System Context Diagram & Container-Level Architecture Diagram
- **[data-flow.md](./data-flow.md)** — Component Interaction, Job Submission, Scheduling/Execution, and Failure Recovery Diagrams
- **Architecture Decision Records (ADRs):**
  - [ADR-001: Modular Monolith with Separately Deployable Background Processes](../decisions/ADR-001-architecture-style.md)
  - [ADR-002: Apache Kafka for Asynchronous Event Processing](../decisions/ADR-002-message-broker.md)
  - [ADR-003: PostgreSQL as the Primary Source of Truth](../decisions/ADR-003-primary-database.md)
  - [ADR-004: At-Least-Once Delivery and Idempotent Processing](../decisions/ADR-004-job-delivery-semantics.md)

---

## 1. Overall System Architecture & Technology Stack

The platform uses a **modular monolith architecture** in TypeScript with **separately deployable runtime processes** (`API`, `Scheduler & Outbox Relay`, and `Workers`) plus a React frontend. This avoids premature microservices sprawl while allowing each workload to scale and fail independently (see [ADR-001](../decisions/ADR-001-architecture-style.md)).

| Layer | Technology | Responsibility | Why It Exists |
|---|---|---|---|
| **Frontend** | React + TypeScript | Job submission, filtering, schedule management, attempt timeline, DLQ controls, admin analytics UI | Type-safe interactive dashboard for `USER` and `ADMIN` roles |
| **Backend Runtime** | Node.js + Express.js + TypeScript | REST API server, modular domain core, scheduler loop, outbox relay, worker runtime | Shared language/tooling, strong async I/O, low-friction modular boundaries |
| **Primary Database** | PostgreSQL + Prisma | Source of truth for users, jobs, schedules, execution attempts, state transitions, audit logs, and outbox rows | ACID transactions, row-level locking (`SKIP LOCKED`), unique constraints, rich indexing ([ADR-003](../decisions/ADR-003-primary-database.md)) |
| **Messaging** | Apache Kafka | Asynchronous event streaming (`job.dispatch`, `job.status`, `job.dlq`) | Decouples dispatch from execution, provides durable partitioned logs & horizontal consumer groups ([ADR-002](../decisions/ADR-002-message-broker.md)) |
| **Cache & Coordination** | Redis | Short-lived read caching, API rate limiting, Socket.IO pub/sub adapter, fast worker heartbeat TTLs | Offloads hot reads and enables multi-instance WebSocket fan-out without polluting PostgreSQL |
| **Real-Time** | Socket.IO | Authenticated push updates of job lifecycle changes to dashboards | Eliminates heavy client HTTP polling for live status tracking |
| **Containers** | Docker + Docker Compose | Reproducible local multi-service stack and portable runtime artifacts | Ensures parity across developer machines and CI |
| **Orchestration** | Kubernetes | Deployments, Services, ConfigMaps, Secrets, health probes, worker/API autoscaling (HPA) | Resilient multi-replica orchestration in production-like environments |
| **Cloud** | AWS | Managed hosting target (planned Day 20) | Demonstrates cloud-native networking, security, and managed DB/broker trade-offs |
| **Monitoring** | Prometheus + Grafana | Metrics scraping (`/metrics`), PromQL queries, operational dashboards & alerting readiness | Visibility into latency, throughput, outbox lag, Kafka lag, DLQ depth, and worker health |
| **CI/CD** | GitHub Actions | Automated lint, type-check, tests, and container builds | Keeps `main` stable and catches regressions early |
| **API Contract** | Swagger / OpenAPI + Postman | Interactive contract documentation and repeatable API tests | Clear boundary for frontend, QA, and external consumers |
| **Load Testing** | k6 | Synthetic throughput and latency stress testing (Day 17) | Validates design targets honestly and surfaces bottlenecks |

---

## 2. Component Responsibilities

Each component owns a clearly bounded set of responsibilities. No two components compete to own the same durable truth.

| Component | Primary Responsibilities | Explicitly Does NOT Own |
|---|---|---|
| **React Frontend** | Render dashboard UI, submit validated user inputs, display job/schedule status, attempt history, DLQ actions, and admin views; listen to Socket.IO events. | Authorization enforcement, scheduling timers, direct DB/broker access. |
| **Backend API (`Express`)** | Expose versioned REST endpoints (`/api/v1/*`), validate payloads/query params, enforce pagination/bounds, orchestrate transactional reads/writes via domain services, expose `/healthz`, `/readyz`, `/metrics`. | Running long-lived job handlers, polling due jobs, directly producing un-transactional Kafka messages on submit. |
| **Auth & Authorization Module** | Authenticate human users (`USER`, `ADMIN`), verify tokens, hash passwords, enforce RBAC + resource ownership checks (anti-IDOR), isolate non-human `WORKER` credentials. | Job execution logic, storing session state in local process memory. |
| **PostgreSQL** | Durable source of truth for all relational state, unique constraints (`idempotencyKey`), state machine transitions, row-level locks (`SKIP LOCKED`), execution attempt history, audit logs, and outbox rows. | Executing business handlers or replacing Kafka for high-fan-out async event streaming. |
| **Scheduler Service** | Poll PostgreSQL for due jobs (`next_run_at <= now()`), atomically claim them (`SKIP LOCKED`), advance recurring schedules inside the same transaction, write `QUEUED` + outbox events, and run expired-lease recovery sweeping. | Executing task payloads, sleeping in memory for future jobs, managing human user auth. |
| **Transactional Outbox** | Logical PostgreSQL table + shared helper enforcing atomic persistence of state changes and pending domain events in one DB transaction. | Publishing directly over the network (that is the Relay's job). |
| **Kafka Publisher (Outbox Relay)** | Poll unpublished outbox rows, publish them to appropriate Kafka topics (`job.dispatch`, `job.status`, `job.dlq`) with broker acks, mark rows published, back off on broker outages, expose backlog metrics. | Modifying business job states or deciding when delayed jobs become due. |
| **Apache Kafka Broker** | Durably buffer and partition ready-to-run event streams, distribute work across consumer groups, retain replayable logs within retention windows, host `job.dlq`. | Acting as a delayed scheduler, storing queryable relational job state, handling job cancellations. |
| **Distributed Workers** | Consume `job.dispatch` via consumer groups, claim execution leases in PostgreSQL, enforce timeouts & concurrency caps, run registered typed handlers, renew heartbeats/leases, classify errors, persist outcomes + outbox events, gracefully shut down. | Polling future `SCHEDULED` jobs, serving human REST/UI traffic, executing arbitrary untrusted user code. |
| **Redis** | Serve short-lived read caches, per-user/route rate-limiting counters, Socket.IO cross-replica pub/sub adapter, and fast worker liveness TTL lookups. | Durable storage of jobs, schedules, outbox events, or sole authority for execution correctness. |
| **Socket.IO Gateway** | Authenticate WebSocket connections, scope clients to authorized rooms (`user:<id>` or `role:ADMIN`), emit real-time job lifecycle updates received from `job.status`. | Acting as the durable record of status transitions (clients re-sync via REST if disconnected). |
| **Prometheus** | Periodically scrape `/metrics` endpoints from API, Scheduler/Relay, and Workers (plus Kafka/Postgres exporters where added), store time-series metrics. | Application business logic or long-term historical relational auditing. |
| **Grafana** | Query Prometheus via PromQL to display latency, throughput, error rate, retry/DLQ count, outbox lag, and worker fleet dashboards. | Storing authoritative metrics or mutating system state. |

---

## 3. Job Execution Architecture (End-to-End 12 Steps)

See the visual sequences in [data-flow.md](./data-flow.md). The full lifecycle follows 12 ordered steps:

1. **Job Submission:** Authenticated `USER` (or `ADMIN`) sends `POST /api/v1/jobs` with job type, validated payload, optional schedule (immediate, delayed, or recurring), retry config, and optional `Idempotency-Key`. API verifies auth, RBAC, and Redis rate limit.
2. **Database Persistence:** Inside one PostgreSQL transaction, the API enforces uniqueness on `(userId, idempotencyKey)`, creates the job (`CREATED -> SCHEDULED` with UTC `next_run_at`), and creates a parent schedule rule if recurring.
3. **Scheduling:** The job rests durably in PostgreSQL until its `next_run_at` timestamp arrives. No timers live in Node.js memory and no messages are delayed in Kafka.
4. **Identifying Due Jobs:** The Scheduler loop periodically queries PostgreSQL using the database clock (`now()`) and a composite index `(status, next_run_at)` for rows in `SCHEDULED` (or ready `RETRYING`) where `next_run_at <= now()`.
5. **Safe Job Claiming:** Multiple Scheduler replicas coordinate without race conditions using `SELECT ... FOR UPDATE SKIP LOCKED`, ensuring each due occurrence is claimed by only one scheduler transaction.
6. **Outbox Event Creation:** Inside that *same* transaction, the Scheduler moves the job to `QUEUED`, advances the recurring schedule (if applicable), and inserts a `job.dispatch` row into the `outbox_events` table.
7. **Kafka Event Publishing:** The Outbox Relay reads unpublished outbox rows (`FOR UPDATE SKIP LOCKED`), publishes them to Kafka `job.dispatch` (`acks=all`), and marks `published_at = now()`.
8. **Worker Consumption:** Distributed Workers belonging to the same Kafka consumer group pull messages from assigned partitions, respecting local concurrency caps for backpressure.
9. **Execution Claim & Idempotency:** Before running any task logic, the worker opens a PostgreSQL transaction to conditionally transition `QUEUED -> RUNNING`, set `lease_owner` and `lease_expires_at`, increment a monotonic **fencing token**, and insert an execution attempt row. If the job is already `COMPLETED`, `CANCELLED`, or actively leased, the worker skips execution and acknowledges the Kafka message (idempotent no-op).
10. **Job Execution:** The worker invokes the matching **pre-registered typed handler** with a bounded execution timeout, periodically renewing its lease heartbeat if long-running.
11. **Result Persistence:** In one PostgreSQL transaction, the worker runs a **fenced conditional update** (`WHERE status='RUNNING' AND lease_owner=:id AND fencing_token=:token`) to record `COMPLETED` (or `RETRYING`/`FAILED`/`DEAD_LETTERED` per retry policy), closes the attempt row, and inserts a `job.status` (and optionally `job.dlq`) outbox row. Only *after* DB commit does the worker commit its Kafka consumer offset.
12. **Status Notification:** The Outbox Relay publishes `job.status` to Kafka; the API consumes it and pushes a scoped update over Socket.IO (via Redis adapter) to connected dashboards, while Prometheus scrapes updated counters/histograms.

### Why Apache Kafka Is NOT Used as a Delayed Scheduler

Kafka is an **append-only, sequential log** built for high-throughput ordered streaming — not a random-access time index. Using Kafka for delayed scheduling causes severe engineering problems:
- **Blocked partitions:** Sleeping inside a consumer waiting for a future timestamp freezes every other message behind it on that partition and triggers consumer-group rebalances (`max.poll.interval.ms`).
- **No efficient cancellation or editing:** You cannot cheaply update or delete a specific future record sitting in the middle of a Kafka log.
- **No flexible querying:** Dashboards cannot ask Kafka *"show me all my delayed jobs due next Tuesday."*
- **Delay-topic explosion:** Simulating arbitrary delays with fixed retry/delay topics (e.g., `delay-1m`, `delay-1h`) still fails to support exact timestamps, cron schedules, or easy rescheduling.

**Our rule:** PostgreSQL owns **time and state**; Kafka owns **asynchronous transport of work that is ready right now**.

---

## 4. Database and Messaging Reliability

### Core Reliability Mechanisms
- **PostgreSQL as Source of Truth:** Every durable fact (job state, schedule rule, attempt outcome, audit record, outbox row) is persisted in ACID transactions.
- **Transactional Outbox Pattern:** Eliminates dual-write inconsistencies between PostgreSQL and Kafka. State change and event intent commit together or roll back together.
- **At-Least-Once Message Delivery:** Both the Outbox Relay (retrying unpublished rows) and Kafka consumers (committing offsets *after* DB persistence) intentionally favor occasional duplicates over silent message loss.
- **Idempotent Job Processing & Duplicate Handling:**
  - *Submission layer:* Unique constraint on `(userId, idempotencyKey)` deduplicates retried HTTP requests.
  - *Dispatch/Execution layer:* Conditional `WHERE status = 'QUEUED'` transitions and fencing tokens prevent duplicate Kafka messages from executing finished or cancelled jobs again.
- **Consumer Acknowledgment Strategy:** **Manual offset commit** strictly *after* PostgreSQL commits either the execution outcome or the idempotent skip decision. Auto-commit is prohibited for job dispatch consumers.
- **Worker Crash Recovery:** Heartbeats renew `lease_expires_at`. A periodic **Lease Recovery Sweeper** detects `RUNNING` jobs with expired leases and moves them to `RETRYING` (or `DEAD_LETTERED`), incrementing the fencing token so a waking "zombie worker" cannot overwrite the new attempt.
- **Retry Handling:** Transient errors use bounded `maxAttempts` and **exponential backoff with jitter**, scheduled back in PostgreSQL (`next_run_at`) rather than blocking Kafka consumers.
- **Dead Letter Queue (DLQ):** Exhausted retries or permanent/poison-pill errors transition the job to `DEAD_LETTERED`, record a durable DLQ entry in PostgreSQL, and emit a `job.dlq` event for alerting and audited manual replay.

### Database Transaction Boundaries

| Operation | Single Atomic Transaction Contains | Why It Must Be Atomic |
|---|---|---|
| Job submission | Job insert (`CREATED`/`SCHEDULED`) + optional Schedule insert + optional initial outbox event | Prevents orphan schedules or duplicate jobs on partial failure |
| Scheduler due claim | Lock due rows (`SKIP LOCKED`) + Job `-> QUEUED` + advance recurring `next_run_at` + insert `job.dispatch` outbox row | Prevents double-claiming and lost dispatch events |
| Outbox publish mark | Lock unpublished row + (publish outside DB tx!) + separate short UPDATE `published_at = now()` | Never hold a DB transaction open across slow network I/O to Kafka |
| Worker execution claim | Conditional Job `-> RUNNING` + increment `fencing_token` + set lease + insert `job_attempt` | Guarantees at most one active lease owner per fencing token |
| Worker finalization | Fenced Job `-> COMPLETED/RETRYING/FAILED/DEAD_LETTERED` + update `job_attempt` + insert `job.status`/`job.dlq` outbox row | Prevents state/attempt/notification drift |
| Lease recovery sweep | Conditional Job `-> RETRYING/DEAD_LETTERED` (`lease_expires_at < now()`) + close stale attempt + increment `fencing_token` + outbox row | Prevents recovering a job that just finished committing |

> **Important Transaction Discipline:** Never perform external network calls (sending an email, calling Kafka, calling a webhook) *inside* an open PostgreSQL transaction. Keep DB transactions short to avoid exhausting connection pools and holding locks.

### Message Delivery Guarantee vs. Job Execution Guarantee

These two concepts are often confused:
- **Message delivery guarantee (Broker ↔ Consumer):** *At-least-once.* Kafka and the Outbox Relay guarantee a dispatch message arrives **one or more times**, unless Kafka retention expires before consumption.
- **Job execution guarantee (Platform ↔ External World):** *At-least-once execution with idempotent state transitions inside our platform — NOT exactly-once execution.*
  - Inside **PostgreSQL**, our fencing tokens and unique constraints ensure a single job occurrence transitions to `COMPLETED` only once.
  - For **external side effects** (e.g., charging a credit card or sending an email over the network), a worker can complete the external HTTP call and crash **1 millisecond before** committing `COMPLETED` in PostgreSQL. When another worker retries, the external API is called twice unless that downstream API also supports an idempotency key.
  - Therefore, we **never claim exactly-once execution** (see [ADR-004](../decisions/ADR-004-job-delivery-semantics.md)).

---

## 5. Scalability Architecture

| Scaling Dimension | Approach | Key Limitation / Trade-Off |
|---|---|---|
| **Multiple API Instances** | Stateless Express servers behind a Load Balancer / Kubernetes Service; Redis pub/sub adapter bridges Socket.IO rooms across replicas. | Adds Redis pub/sub hop and shared connection-pool sizing requirements against PostgreSQL. |
| **Multiple Scheduler Instances** | Run 2+ Scheduler replicas concurrently; PostgreSQL `FOR UPDATE SKIP LOCKED` divides due-job batches without duplicate claims. | At very high poll rates (thousands/sec), excessive polling causes DB CPU contention; mitigated with batch claiming, partial indexes, and jittered poll intervals. |
| **Multiple Worker Instances** | Stateless worker pods join one Kafka consumer group; Kubernetes HPA scales replicas based on CPU or (future) consumer lag / custom metrics. | Parallelism is bounded by the **Kafka topic partition count** — extra workers beyond partition count sit idle. |
| **Kafka Partitions & Consumer Groups** | Create dispatch topics with multiple partitions (e.g., 6–12+ initially tuned during load testing). Choose partition key carefully (`jobId` for even spread, or `userId` only if per-user ordering is required). | Using `userId` can create **hot partitions** if one heavy user floods jobs; using `jobId` spreads load evenly but drops cross-job ordering for a user. |
| **Database Connection Management** | Bounded Prisma/PostgreSQL connection pools per process (`pool_size`), short transactions, and (at production scale) **PgBouncer** transaction pooling in front of PostgreSQL. | Total connections = `replicas * pool_size`; autoscaling workers without a pooler can exhaust PostgreSQL `max_connections`. |
| **Redis Coordination** | Single lightweight store for caching, rate limiting, Socket.IO adapter, and fast heartbeat TTLs; HA mode (replication/sentinel or managed ElastiCache) in production. | Redis is NOT durable job state; cache invalidation adds small complexity and stale-read windows (kept short via TTL). |
| **Load Balancing** | Round-robin / least-connections HTTP load balancing; sticky sessions optional or unnecessary with WebSocket transport upgrade + Redis adapter. | Socket.IO polling fallback (if used) needs sticky sessions at ingress; WebSocket-only avoids that constraint. |
| **Worker Autoscaling** | Kubernetes Horizontal Pod Autoscaler (HPA) initially on CPU/memory, optionally extended later with KEDA scaling on Kafka consumer lag. | Rapid scale-up triggers Kafka consumer group rebalances; tune graceful shutdown and cooperative sticky assignment. |
| **Potential DB Bottlenecks** | Heavy polling of `jobs` and `outbox_events`, large `job_attempts` table growth, lock contention on hot indexes. | Mitigate with composite/partial indexes (`WHERE status = 'SCHEDULED'`, `WHERE published_at IS NULL`), batching, outbox cleanup/pruning, and future table partitioning or CDC relay (Debezium). |

---

## 6. Failure Scenarios Matrix

> **Honesty Note:** All recovery behaviors below describe the **target design** to be implemented and verified in Days 6–17. None are claimed as implemented or tested today.

| # | Scenario | What Happens? | Data Potentially Affected | How System Recovers | Responsible Component |
|---|---|---|---|---|---|
| 1 | **Backend API unavailable** | Clients cannot submit new jobs, query status, or receive API-hosted Socket.IO pushes. | No committed DB data lost; in-flight un-committed HTTP requests fail (client retries with `Idempotency-Key`). | Load balancer routes to healthy API replicas; Kubernetes restarts crashed pod via readiness/liveness probes; already-scheduled jobs keep running! | Load Balancer / Kubernetes / API |
| 2 | **PostgreSQL unavailable** | **Full control-plane outage:** API fails writes/reads, Scheduler cannot claim due jobs, Workers cannot claim leases or finalize results. | No committed data lost (assuming durable volume/RDS durability). In-flight external side effects cannot record completion until DB returns. | Readiness probes mark dependent services unready; clients receive `503`; Relay/Scheduler/Workers retry with backoff; once DB returns, expired leases recover automatically. | PostgreSQL / Managed RDS / Recovery Sweeper |
| 3 | **Kafka unavailable** | New jobs still commit to PostgreSQL and move to `QUEUED` with outbox rows, but dispatch/status delivery stalls. | Zero committed PostgreSQL jobs lost. Outbox backlog grows and live dashboard pushes lag. | Outbox Relay leaves rows unpublished, backs off, increments backlog metric/alert, and drains backlog automatically when Kafka recovers. | Outbox Relay / Kafka |
| 4 | **Redis unavailable** | Read caching misses, Socket.IO cross-replica fan-out pauses, fast heartbeat cache degrades, rate limiting hits fallback policy. | Zero durable job/schedule/attempt data lost (PostgreSQL remains authoritative). | Services log degraded mode and continue core DB-backed scheduling; rate limiter uses configured fail-open/in-memory/fail-closed policy; clients resync via REST when Redis recovers. | API / Worker / Redis |
| 5 | **Worker crashes mid-execution** | Job remains `RUNNING` with a stale `lease_owner`; external task may have partially executed. | In-flight attempt unfinished; non-idempotent external call could be repeated on retry. | Lease expires (`lease_expires_at < now()`); Lease Recovery Sweeper increments fencing token and transitions job to `RETRYING` (or `DEAD_LETTERED` if exhausted). | Lease Recovery Sweeper / Scheduler |
| 6 | **Worker receives duplicate message** | Broker redelivery or relay retry sends an already-seen dispatch event. | None if idempotent guards work; external side effects protected only when downstream supports idempotency. | Worker checks PostgreSQL status/lease; skips if `COMPLETED`/`CANCELLED`/actively leased and commits Kafka offset as an idempotent no-op. | Worker + PostgreSQL |
| 7 | **Scheduler crashes** | Due jobs temporarily pause being moved from `SCHEDULED -> QUEUED` until another replica picks up. | Zero data lost; PostgreSQL transaction rolls back cleanly if crash happened pre-commit. | Other Scheduler replicas immediately pick up remaining due rows; Kubernetes restarts crashed pod; missed recurring runs follow the coalesced misfire policy. | Scheduler Replicas / Kubernetes |
| 8 | **Kafka publisher (Outbox Relay) crashes** | Unpublished outbox rows accumulate temporarily; a message may be published twice if crash occurred between broker ACK and DB `published_at` update. | Zero lost events; possible duplicate `job.dispatch` message (handled by idempotency). | Restarted/sibling Relay picks up unpublished rows (`published_at IS NULL`) and resumes; downstream workers safely deduplicate. | Outbox Relay + Worker Idempotency |
| 9 | **Network connectivity interrupted** | Timeouts between API↔DB, Relay↔Kafka, or Worker↔DB; possible stalled "zombie worker" after partition heals. | Possible duplicate delivery or wasted re-execution during split-brain. | Bounded timeouts, retries with exponential backoff, Kafka consumer rebalance, and **fencing tokens** block stale workers from overwriting newer DB state. | All Components (fencing + timeouts) |
| 10 | **Job execution repeatedly fails** | Poison-pill payload or broken downstream dependency causes repeated errors. | Job cannot finish automatically; risk of wasted worker capacity if unmitigated. | Bounded `maxAttempts` + exponential backoff with jitter; once exhausted (or non-retryable), transition to `DEAD_LETTERED` + Kafka `job.dlq`; await audited manual replay. | Worker / Retry Policy / Admin |

---

## 7. Deployment Architecture (Local vs. Production)

These diagrams distinguish our **local development setup** (Docker Compose) from the **proposed production cloud architecture** (Kubernetes on AWS). Nothing is configured or deployed today.

### Deployment Architecture Diagram

```mermaid
flowchart TB
    subgraph LOCAL["Local Development (Docker Compose — Single Host)"]
        L_UI["React Dev/Static Container"]
        L_API["API + Socket.IO Container\n(1 replica)"]
        L_SCHED["Scheduler + Outbox Relay\n(1-2 replicas)"]
        L_WRK["Worker Containers\n(2 replicas)"]
        L_PG[("PostgreSQL Container\n(Local Volume)")]
        L_KFK["Apache Kafka Container\n(Single Broker KRaft)"]
        L_RED[("Redis Container")]
        L_OBS["Prometheus + Grafana Containers"]

        L_UI --> L_API
        L_API --> L_PG
        L_API --> L_RED
        L_SCHED --> L_PG
        L_SCHED --> L_KFK
        L_KFK --> L_WRK
        L_WRK --> L_PG
        L_WRK --> L_RED
        L_OBS -.-> L_API
        L_OBS -.-> L_SCHED
        L_OBS -.-> L_WRK
    end

    subgraph PROD["Proposed Production Target (AWS + Kubernetes / CI/CD)"]
        GH["GitHub Actions CI/CD\n(Test, Lint, Build & Push Image)"]
        ECR["Container Registry\n(AWS ECR / GHCR)"]
        CDN["Frontend Hosting / CDN\n(S3 + CloudFront or Nginx Ingress)"]
        ING["AWS ALB / Kubernetes Ingress\n(TLS / HTTPS)"]

        subgraph EKS["Kubernetes Cluster (e.g., AWS EKS)"]
            P_API["API + Socket.IO Deployment\n(HPA: 2+ pods, probes)"]
            P_SCH["Scheduler & Relay Deployment\n(2+ pods, probes)"]
            P_WRK["Worker Deployment\n(HPA: 3+ pods, graceful drain)"]
            P_OBS["Prometheus + Grafana\n(Monitoring Namespace)"]
            P_CFG["ConfigMaps & Secrets\n(Env / External Secrets)"]
        end

        subgraph MANAGED["Managed Stateful Tier (Multi-AZ Target)"]
            RDS[("Amazon RDS\nPostgreSQL (Multi-AZ + Backups)")]
            MSK["Amazon MSK (Apache Kafka)\n(Multi-AZ Brokers)"]
            ELC[("Amazon ElastiCache\nRedis (Primary + Replica)")]
        end

        GH -->|"Push Tagged Images"| ECR
        ECR -->|"Deploy"| EKS
        CDN --> ING
        ING --> P_API
        P_API --> RDS
        P_API --> ELC
        P_SCH --> RDS
        P_SCH --> MSK
        MSK --> P_WRK
        P_WRK --> RDS
        P_WRK --> ELC
        P_CFG -.-> P_API
        P_CFG -.-> P_SCH
        P_CFG -.-> P_WRK
        P_OBS -.-> P_API
        P_OBS -.-> P_SCH
        P_OBS -.-> P_WRK
    end
```

### Local vs. Production Comparison

| Aspect | Local Development (Docker Compose) | Proposed Production (AWS + Kubernetes) |
|---|---|---|
| **Compute** | Single developer machine via Compose | Kubernetes Deployments with rolling updates, resource requests/limits, liveness/readiness probes, and HPA |
| **PostgreSQL** | Single containerized instance with bind/named volume | Managed Amazon RDS for PostgreSQL (automated backups, Multi-AZ failover, optional PgBouncer) |
| **Kafka** | Single-broker KRaft container (no replication fault tolerance) | Multi-AZ Amazon MSK (replication factor ≥ 3, durable partitioning) or cost-aware self-managed option |
| **Redis** | Single container | Managed Amazon ElastiCache (Redis) with failover |
| **Frontend** | Local Vite dev server / Nginx container | Static bundle served behind CDN/Ingress with HTTPS |
| **Secrets & TLS** | Local `.env` (gitignored, modeled on `.env.example`) | Kubernetes Secrets / AWS Secrets Manager + ACM TLS at ALB |
| **CI/CD** | Manual local runs | GitHub Actions: lint → type-check → unit/integration tests → Docker image build/scan → deploy |
| **Observability** | Local Prometheus + Grafana containers | Cluster Prometheus + Grafana with persistent storage & alerting rules |

*(Note: Managed AWS services like EKS/MSK/RDS carry real cloud cost; final Day 20 deployment will confirm a cost-conscious topology before provisioning any resources.)*

---

## 8. Architecture Quality Review

| Review Area | Assessment | Action / Mitigation |
|---|---|---|
| **Circular Dependencies** | Clean unidirectional flow inside the modular monolith: Entrypoints → Domain Services → State Machine / Outbox → Infrastructure Adapters. | Enforce via folder boundaries and import conventions starting Day 2. |
| **Unnecessary Complexity** | Avoided premature microservices, custom Raft/consensus engines, and CDC pipelines for MVP. | Polling outbox relay and single codebase keep cognitive load manageable while still production-minded. |
| **Contradictory Responsibilities** | Ownership is cleanly split: PostgreSQL = state/time; Scheduler = due claims; Relay = Kafka publish; Kafka = async transport; Worker = execution; Redis = ephemeral cache/pub-sub. | Verify during Day 3–8 reviews that API never bypasses outbox and workers never poll `SCHEDULED` jobs. |
| **Single Points of Failure (SPOFs)** | **Primary PostgreSQL instance** is the key remaining SPOF in single-node deployments; **single-broker Kafka** is a local-only SPOF. | Mitigated in production via Multi-AZ RDS + Multi-AZ MSK + Redis HA; API, Scheduler, and Workers are all multi-replica stateless processes. |
| **Database Bottlenecks** | Polling `jobs` & `outbox_events` plus unbounded `job_attempts` history can pressure PostgreSQL under heavy load. | Add targeted partial/composite indexes, batch queries, connection pooling/PgBouncer, outbox retention pruning, and Day 17 k6 load testing. |
| **Message Delivery Risks** | At-least-once relay/consumer can emit duplicates; Kafka consumer rebalance can disrupt slow workers. | Manual offset commits *after* DB commits, no sleep loops in consumers, idempotency keys, fencing tokens, and graceful shutdown drain windows. |
| **Concurrency Problems** | Races between (a) two schedulers, (b) cancel vs. worker start, (c) expired lease vs. waking zombie worker. | `FOR UPDATE SKIP LOCKED`, conditional `WHERE status = ...` updates, monotonic fencing tokens checked on every terminal update. |
| **Security Considerations** | Human vs. worker auth isolation, IDOR on user jobs, payload validation, Redis fallback during abuse, secrets hygiene. | RBAC + ownership guards, isolated machine credentials for workers, schema/size validation, rate limits, secret redaction, non-root containers. |

---

## 9. Unresolved Design Decisions (Explicitly Open)

These decisions are intentionally deferred to the relevant implementation days rather than silently assumed:

1. **Outbox Relay Packaging:** Run the Outbox Relay as a loop inside the **Scheduler process** (simpler deployment, fewer containers — baseline assumption) vs. a **separate process** (independent scaling/isolation). Revisit on Day 7.
2. **Socket.IO `job.status` Fan-Out Pattern:** Single shared Kafka consumer group across API replicas + Redis pub/sub adapter (avoids duplicate events) vs. per-replica consumer group. Confirm on Day 12.
3. **Kafka Topic Topology & Partition Keys:** Exact topic names, replication factor (local vs. prod), partition counts, and `jobId` vs. `userId` partition key trade-off. Decide on Day 7.
4. **Prisma vs. Raw SQL for `SKIP LOCKED`:** Prisma's typed query API does not natively expose `FOR UPDATE SKIP LOCKED` directly in all operations; expect targeted parameterized `$queryRaw` inside `prisma.$transaction` for scheduler/relay claiming. Confirm on Days 3 & 6.
5. **Redis Down Rate-Limit Policy:** Whether auth/submit endpoints should **fail open** (availability first, risk temporary abuse) or **use a small in-memory fallback limiter** when Redis is unreachable. Decide on Day 11.
6. **Outbox & Attempt Retention Policy:** Pruning window and archival strategy for published `outbox_events` and old `job_attempts` rows. Decide during Days 3–16.
7. **Recurring Schedule DST / Misfire Edge Cases:** Exact cron library and policy for skipped/ambiguous local times. Confirm on Day 5.
8. **AWS Production Topology & Cost Ceiling:** Exact choice between EKS vs. ECS/EC2 and MSK vs. self-hosted Kafka based on portfolio budget. Confirm before Day 20.
