# PROJECT_BLUEPRINT.md — Distributed Job Scheduling & Execution Platform

This document is the permanent architectural and roadmap reference for the **Distributed Job Scheduling & Execution Platform**. Pair it with `AGENTS.md` before starting any day's work.

---

## 1. Project Vision

Build a production-minded, fault-tolerant distributed platform capable of scheduling, dispatching, executing, monitoring, and recovering one-off and recurring jobs at scale.

This is a **7-day advanced portfolio engineering project** *(revised from the original 20-day plan)* designed to demonstrate:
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

## 5. Revised 7-Day Roadmap

> **Timeline Revision Note:** Originally planned as a 20-day roadmap, the delivery timeline has been revised to **7 days total**. All architecture decisions, requirements, and technology choices remain preserved. **Each daily task prompt is authoritative for its exact implementation scope.**

### Completed Milestones

- **DAY 1 — Requirements Engineering & Project Foundation** *(Completed)*
  - `AGENTS.md`, `PROJECT_BLUEPRINT.md`
  - `docs/requirements.md`, `docs/glossary.md`, `docs/project-scope.md`
- **DAY 2 — High-Level Design (HLD)** *(Completed)*
  - `docs/architecture/HLD.md`, `docs/architecture/system-context.md`, `docs/architecture/data-flow.md`
  - `ADR-001` through `ADR-004`

### Remaining Roadmap

- **DAY 3 — Low-Level Design + Project Foundation**
  - Database schema and ER diagram.
  - API contracts.
  - Backend and frontend initialization.
  - PostgreSQL and Prisma.
  - Docker development environment.
  - Authentication and initial job management APIs.

- **DAY 4 — Scheduler + Distributed Execution**
  - Scheduler implementation.
  - Kafka integration.
  - Transactional outbox.
  - Distributed workers.
  - Job execution and state management.

- **DAY 5 — Reliability + Frontend**
  - Redis integration.
  - Idempotency.
  - Retry policies and DLQ.
  - Worker heartbeats and recovery.
  - React dashboard.
  - Socket.IO real-time updates.

- **DAY 6 — Deployment + DevOps**
  - Docker Compose finalization.
  - Kubernetes manifests and local deployment.
  - AWS deployment.
  - GitHub Actions CI/CD.
  - Environment configuration and security.

- **DAY 7 — Testing + Monitoring + Final Release**
  - Unit and integration testing.
  - k6 load testing.
  - Prometheus and Grafana.
  - Failure scenario testing.
  - Documentation.
  - Final GitHub release and demonstration.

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
