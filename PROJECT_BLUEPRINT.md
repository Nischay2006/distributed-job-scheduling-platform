# PROJECT_BLUEPRINT.md — Distributed Job Scheduling & Execution Platform

This document is the permanent architectural and roadmap reference for the **Distributed Job Scheduling & Execution Platform**. Pair it with `AGENTS.md` before starting any day's work.

---

## 1. Project Vision

Build a production-minded, fault-tolerant distributed platform capable of scheduling, dispatching, executing, monitoring, and recovering one-off and recurring jobs at scale.

This is a **20-day advanced portfolio engineering project** designed to demonstrate:
- Backend engineering & clean modular TypeScript architecture
- Distributed systems fundamentals (reliability, idempotency, retries, failure recovery, transactional outbox)
- Asynchronous event-driven processing & real-time observability
- Containerization, orchestration, CI/CD, cloud infrastructure, and load testing

---

## 2. Technology Stack

| Layer | Technology | Primary Role |
|---|---|---|
| Frontend | React + TypeScript | Job management dashboard & real-time execution view |
| Backend | Node.js + Express + TypeScript | REST API, scheduler loop, worker runtime |
| Database | PostgreSQL + Prisma | Durable source of truth (jobs, schedules, attempts, outbox) |
| Messaging | Apache Kafka | Asynchronous event streaming & worker dispatch pipeline |
| Cache / Coordination | Redis | Caching, rate limiting, lightweight coordination / locks |
| Real-time | Socket.IO | Live job state updates pushed to connected dashboards |
| Containers | Docker + Docker Compose | Reproducible local multi-service environment |
| Orchestration | Kubernetes | Scalable deployment, health probes, worker autoscaling |
| Cloud | AWS | Cloud hosting & managed infrastructure (deployment phase) |
| CI/CD | GitHub Actions | Automated linting, type-checking, tests, and image builds |
| Monitoring | Prometheus + Grafana | Metrics collection, alerting, operational dashboards |
| Load Testing | k6 | Throughput, latency, and bottleneck verification |
| API Documentation | Swagger / OpenAPI | Versioned, interactive API contract |
| API Testing | Postman | Repeatable API integration test collections |

---

## 3. High-Level Architecture

The platform avoids unnecessary microservices and favors a **modular architecture** with clean logical boundaries (separately runnable processes where scaling characteristics differ: API, Scheduler/Relay, Worker, Frontend).

```mermaid
flowchart LR
    UI["React + TS Dashboard"] -->|REST API| API["Express API Server"]
    API <-->|Live Updates| SIO["Socket.IO"]
    UI <-->|WebSocket| SIO

    API -->|Tx: Job + Outbox| PG[("PostgreSQL (Source of Truth)")]
    API <-->|Cache / Rate Limit| REDIS[("Redis")]

    SCHED["Scheduler & Outbox Relay"] -->|Poll / Claim Due Jobs| PG
    SCHED -->|Publish Events| KAFKA["Apache Kafka"]

    KAFKA -->|Consume Dispatch Events| WORKER["Distributed Workers"]
    WORKER -->|State Transitions / Idempotency| PG
    WORKER <-->|Locks / Heartbeats / Cache| REDIS
    WORKER -->|Status Events| KAFKA

    PROM["Prometheus"] -->|Scrape /metrics| API
    PROM -->|Scrape /metrics| SCHED
    PROM -->|Scrape /metrics| WORKER
    GRAF["Grafana"] -->|Query| PROM
```

### Core Data Flow

1. **Job Creation:** Client calls the Express API. Inside a single **PostgreSQL transaction**, the job record (and schedule metadata, if recurring) is persisted.
2. **Due-Job Scheduling:** The Scheduler polls PostgreSQL for jobs where `next_run_at <= now()` using safe row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED` or equivalent transactional claiming) so multiple scheduler instances do not blindly double-claim the same due occurrence.
3. **Reliable Publishing (Transactional Outbox):** State transition + outbox event row are written in the same PostgreSQL transaction. A relay publishes unpublished outbox rows to Kafka and marks them published — preventing dual-write loss if Kafka or the process fails right after the DB commit.
4. **Asynchronous Execution:** Workers consume job-dispatch events from Kafka (at-least-once delivery), verify idempotency/state against PostgreSQL, execute the job handler, record attempt outcome, and handle retries/backoff or dead-letter routing on failure.
5. **Real-Time & Observability:** Status updates propagate to the React dashboard via Socket.IO; Prometheus scrapes metrics from API, scheduler, and worker processes for Grafana dashboards.

---

## 4. Key Reliability Principles & Failure Scenarios

| Principle | Failure Scenario Addressed | Mitigation Strategy |
|---|---|---|
| PostgreSQL as source of truth | In-memory or cache loss restarts wipe pending jobs | Durable relational storage with explicit job/attempt state machine |
| Scheduler ≠ Kafka | Using broker delays makes cancellation, inspection, and rescheduling brittle | Scheduler queries PostgreSQL for due jobs; Kafka only carries ready-to-process events |
| Transactional Outbox | Process crashes after DB commit but before Kafka publish (lost job) | Write job change + outbox row atomically in one DB transaction; relay retries publish |
| At-least-once + Idempotency | Relay or Kafka redelivers a message after network timeout | Idempotency keys, DB unique constraints, and guarded state transitions |
| Worker Failure Recovery | Worker crashes mid-execution and leaves job stuck in `RUNNING` | Lease/heartbeat expiration, timeout sweeper, bounded retries with backoff, DLQ |
| Safe Multi-Instance Scheduling | Two scheduler replicas pick up the same due job simultaneously | Transactional row-level locking / claim semantics + unique execution attempt keys |

**Honesty Constraint:** Do not claim "exactly-once execution." External side effects over a network require explicit idempotency contracts; the platform guarantees **at-least-once dispatch with idempotent handling where implemented**.

---

## 5. Planned 20-Day Roadmap (Proposed Baseline)

> **Note:** This baseline maps the project scope across 20 days. The user's daily task prompt is authoritative for each day's exact scope and may refine this sequence.

- **Day 1:** Requirements, architecture planning, `AGENTS.md`, `PROJECT_BLUEPRINT.md` *(current stage)*
- **Day 2:** Repository structure, TypeScript backend bootstrap, tooling, config, `.env.example`, health endpoint
- **Day 3:** PostgreSQL + Prisma setup, Docker Compose (Postgres, Redis, Kafka), initial schema design
- **Day 4:** Job management REST API (CRUD, validation, error handling, state machine rules)
- **Day 5:** Recurring schedules (cron/interval), job execution attempts, API tests
- **Day 6:** Scheduler service (safe due-job claiming, transaction boundaries, multi-instance safety)
- **Day 7:** Transactional Outbox pattern + Kafka producer/relay integration
- **Day 8:** Kafka consumer & distributed worker runtime with graceful shutdown
- **Day 9:** Idempotency guarantees, duplicate-delivery handling, retries with exponential backoff
- **Day 10:** Dead-letter queue (DLQ), poison-pill handling, worker heartbeat/lease recovery
- **Day 11:** Redis integration (caching, rate limiting, lightweight coordination)
- **Day 12:** Real-time updates with Socket.IO + Redis adapter readiness
- **Day 13:** React + TypeScript frontend dashboard (job list, create/edit/cancel, attempt history)
- **Day 14:** Live dashboard updates, filters, DLQ/retry controls, polished UX
- **Day 15:** Swagger/OpenAPI documentation + Postman collection
- **Day 16:** Observability with Prometheus metrics, structured logging, Grafana dashboards
- **Day 17:** Comprehensive automated tests (unit + integration) & k6 load testing / bottleneck tuning
- **Day 18:** Production Dockerfiles, hardened Docker Compose, GitHub Actions CI pipeline
- **Day 19:** Kubernetes manifests (Deployments, Services, ConfigMaps, Secrets template, HPA, probes)
- **Day 20:** AWS deployment blueprint/execution, security review, final documentation, portfolio walkthrough

---

## 6. Expected Deliverables

1. Clean, modular TypeScript monorepo/workspace (API, Scheduler, Worker, Frontend)
2. PostgreSQL schema & Prisma migrations enforcing job state and idempotency invariants
3. Reliable event pipeline (Transactional Outbox → Kafka → Workers → Retries / DLQ)
4. Real-time React + TypeScript monitoring and job management UI via Socket.IO
5. Interactive Swagger/OpenAPI spec and Postman collection
6. Automated unit/integration tests and k6 load test scripts + measured results
7. Docker Compose local stack, production Dockerfiles, and GitHub Actions CI
8. Prometheus + Grafana observability configuration and dashboards
9. Kubernetes manifests and AWS deployment documentation/setup
10. Clear architecture docs, decision trade-offs, and safe `.env.example` templates
