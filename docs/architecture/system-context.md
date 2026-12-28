# System Context & Container Architecture

**Document Status:** Day 2 High-Level Design (HLD)  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/requirements.md`  
**Implementation Status:** Design documentation only — no services or infrastructure are deployed yet.

---

## 1. System Context Diagram

The System Context diagram shows the platform as a single boundary surrounded by the human actors, automated workers, and external systems that interact with it.

```mermaid
flowchart TB
    USER["USER (Human Client)\nSubmits, monitors & cancels own jobs"]
    ADMIN["ADMIN (Platform Operator)\nMonitors fleet, analytics, users & DLQ"]
    EXT["External Systems (Optional Targets)\nWebhooks / Notification / Downstream APIs"]
    DEV["Engineering Team / CI\nGitHub Actions & Operators"]

    subgraph PLATFORM["Distributed Job Scheduling & Execution Platform"]
        SYS["Job Scheduling, Dispatch,\nExecution & Monitoring System"]
    end

    USER -->|"HTTPS REST + WebSocket\n(create/view/cancel jobs)"| SYS
    ADMIN -->|"HTTPS REST + WebSocket\n(analytics, users, workers, DLQ)"| SYS
    SYS -->|"HTTPS / Task Calls\n(registered handlers only)"| EXT
    DEV -->|"CI/CD, Dashboards & Logs\n(GitHub Actions, Grafana)"| SYS
```

### Simple Engineering Explanation
- **Human users (`USER` and `ADMIN`)** interact exclusively through the web dashboard and authenticated APIs/WebSockets. They never connect directly to PostgreSQL, Kafka, or Redis.
- **External systems** represent downstream targets invoked by pre-registered job handlers (for example, sending a notification or calling a webhook stub). Because those calls cross a network boundary outside our database transaction, they motivate our **at-least-once + idempotency** design rather than claiming exactly-once execution.
- **Operators and CI (`DEV`)** build, test, deploy, and monitor the platform through GitHub Actions, Prometheus, and Grafana.
- **Non-human `WORKER` processes** live *inside* the platform boundary as trusted background processes with isolated machine identities (detailed in the Container-Level Architecture below).

---

## 2. Container-Level Architecture Diagram

The Container-Level diagram opens the platform box to show each runnable application process, data store, broker, and observability tool. Notice how the backend is a **modular monolith** deployed as distinct runtime roles (`API`, `Scheduler & Outbox Relay`, `Workers`) so each role can scale according to its own workload without splitting into unnecessary microservices (see [ADR-001](../decisions/ADR-001-architecture-style.md)).

```mermaid
flowchart TB
    BROWSER["Web Browser\nReact + TypeScript SPA"]

    subgraph EDGE["Ingress & API Tier"]
        LB["Load Balancer / Ingress\n(TLS Termination)"]
        API["Backend API + Socket.IO Server\nNode.js + Express + TypeScript\n(Stateless, 2+ replicas target)"]
    end

    subgraph BG["Background Process Tier (Same Codebase, Separate Entrypoints)"]
        SCHED["Scheduler & Outbox Relay\nNode.js + TypeScript\n(Due-job polling, lease sweeper, Kafka relay)"]
        WORKER["Distributed Workers\nNode.js + TypeScript\n(Kafka consumers, handler registry, heartbeats)"]
    end

    subgraph DATA["Data, Messaging & Coordination Tier"]
        PG[("PostgreSQL (Source of Truth)\nJobs, Schedules, Attempts,\nUsers, Audit & Outbox")]
        KAFKA["Apache Kafka\nTopics: job.dispatch,\njob.status, job.dlq"]
        REDIS[("Redis\nCache, Rate Limiting,\nSocket.IO Adapter, Liveness TTL")]
    end

    subgraph OBS["Observability Tier"]
        PROM["Prometheus\nScrapes /metrics"]
        GRAF["Grafana\nOperational Dashboards"]
    end

    BROWSER -->|"HTTPS REST + WSS"| LB
    LB -->|"HTTP / WebSocket"| API

    API -->|"Prisma SQL Transactions"| PG
    API <-->|"Cache, Rate Limit,\nSocket.IO Pub/Sub"| REDIS
    API -->|"Consume Status Events\n(for live broadcasts)"| KAFKA

    SCHED -->|"FOR UPDATE SKIP LOCKED\n& Outbox Polling"| PG
    SCHED -->|"Publish Dispatch, Status\n& DLQ Events"| KAFKA

    KAFKA -->|"Consume job.dispatch\n(Consumer Group)"| WORKER
    WORKER -->|"Lease Claim, Heartbeat,\nFenced Result & Outbox Write"| PG
    WORKER <-->|"Fast Heartbeat TTL /\nOptional Coordination"| REDIS

    PROM -->|"Scrape /metrics"| API
    PROM -->|"Scrape /metrics"| SCHED
    PROM -->|"Scrape /metrics"| WORKER
    GRAF -->|"PromQL Queries"| PROM
```

### Simple Engineering Explanation
1. **Why separate `API`, `Scheduler & Outbox Relay`, and `Worker` processes from one codebase?**
   - **API** handles fast, latency-sensitive HTTP/WebSocket traffic (`< 200 ms` target). Heavy background jobs must never block the Express event loop.
   - **Scheduler & Outbox Relay** runs lightweight polling loops against PostgreSQL (`SKIP LOCKED`) to move due jobs into `QUEUED` and forward outbox rows to Kafka. It can run as 2+ replicas safely.
   - **Workers** are CPU/IO-bound task executors that scale directly with Kafka consumer-group load and partition count.
   - Sharing one TypeScript codebase keeps domain types, validation schemas, Prisma access, and state-machine guards **consistent without duplicating code** across microservices.
2. **Why does the API consume `job.status` from Kafka (and use Redis pub/sub for Socket.IO)?**
   - When a worker finishes a job on Replica B, it updates PostgreSQL and writes a status outbox event. The Relay publishes `job.status` to Kafka. The API layer receives it and emits live updates over Socket.IO. Using the Redis pub/sub adapter ensures that even when multiple API replicas run behind a load balancer, the update reaches whichever API instance holds the user's WebSocket connection.
   - *(Alternative noted in [HLD.md](./HLD.md#10-architecture-quality-review-and-unresolved-decisions): a dedicated lightweight notifier or direct API consumption of `job.status` using a unique per-API-replica group vs. single group + Redis adapter. Using one shared consumer group + Redis adapter prevents duplicate broadcasts to the same user.)*
3. **Why is PostgreSQL connected to API, Scheduler, and Workers?**
   - Because PostgreSQL is the **single durable source of truth** ([ADR-003](../decisions/ADR-003-primary-database.md)). Every durable transition — creating a job, claiming a due occurrence, acquiring a worker execution lease, recording an attempt, and writing an outbox event — is enforced transactionally in PostgreSQL.
4. **Why is Redis NOT a dependency for durability?**
   - Redis stores only ephemeral/reconstructible state (read caches, rate-limit counters, Socket.IO pub/sub fan-out, fast heartbeat TTLs). If Redis restarts, durable jobs in PostgreSQL remain safe.

---

## 3. Protocol & Communication Summary

| Source | Target | Protocol | Pattern | Why |
|---|---|---|---|---|
| Browser (`React SPA`) | Ingress / Load Balancer | HTTPS (REST), WSS (Socket.IO) | Request/Response + Server Push | Standard web transport with TLS |
| `API` / `Scheduler` / `Worker` | `PostgreSQL` | TCP (Prisma / PostgreSQL wire protocol) | Transactional SQL | ACID guarantees, row locks, unique constraints |
| `Scheduler / Relay` | `Apache Kafka` | TCP (Kafka producer protocol) | Asynchronous publish (with acks) | Decoupled, durable event streaming |
| `Kafka` | `Worker` / `API` | TCP (Kafka consumer group protocol) | Pull-based batch consumption | Backpressure and horizontal scaling |
| `API` / `Worker` | `Redis` | TCP (RESP) | Get/Set/TTL + Pub/Sub | Low-latency caching, rate limits, live fan-out |
| `Prometheus` | `API` / `Scheduler` / `Worker` | HTTP (`GET /metrics`) | Pull scraping | Low-overhead operational metrics |
| `Grafana` | `Prometheus` | HTTP (PromQL API) | Query | Dashboards and visualizations |

---

## 4. Related Documents

- [HLD.md](./HLD.md) — Complete High-Level Design, component responsibilities, failure matrix, scalability, deployment, and quality review
- [data-flow.md](./data-flow.md) — Component interaction, job submission, scheduling/execution, and failure recovery diagrams
- [ADR-001](../decisions/ADR-001-architecture-style.md) — Modular Monolith with Separately Deployable Background Processes
- [ADR-002](../decisions/ADR-002-message-broker.md) — Apache Kafka for Asynchronous Event Processing
- [ADR-003](../decisions/ADR-003-primary-database.md) — PostgreSQL as the Primary Source of Truth
- [ADR-004](../decisions/ADR-004-job-delivery-semantics.md) — At-Least-Once Delivery and Idempotent Processing
