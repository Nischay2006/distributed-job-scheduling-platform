# Project Scope — Distributed Job Scheduling & Execution Platform

**Document Status:** Day 1 Baseline  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/requirements.md`

This document keeps the 20-day project focused, realistic, and finishable by separating essential MVP capabilities from advanced roadmap features, post-Day-20 enhancements, and explicitly excluded items.

---

## A. Core MVP Features (First Working Reliable Release)

These features are **essential** to prove the core architecture end-to-end (roughly Days 2–10 of the blueprint roadmap):

| Feature | Why It Is Essential | Requirement Traceability | Planned Roadmap Area |
|---|---|---|---|
| **TypeScript Modular Backend Foundation** | Clean separation of API, Scheduler/Relay, and Worker modules, typed config, `.env.example`, health/readiness endpoints. | `NFR-09`, `OBS-06` | Day 2 |
| **PostgreSQL + Prisma Durable Storage** | Source of truth for users, jobs, schedules, execution attempts, state transitions, and outbox events. | `FR-09`, `NFR-05` | Day 3 |
| **Local Docker Compose Stack** | Reproducible PostgreSQL, Redis, and Kafka environment for development and testing. | `NFR-11` | Day 3 |
| **Authentication & Basic RBAC** | Secure registration/login (`USER`, `ADMIN`), ownership enforcement, and isolated non-human `WORKER` identity. | `FR-01`, `SEC-01`–`SEC-04` | Day 4 (or dedicated auth step) |
| **Job CRUD & Lifecycle State Machine** | Submit immediate/delayed jobs, optional `idempotencyKey`, list/filter/paginate own jobs, inspect attempt history, cancel eligible jobs. | `FR-02`, `FR-03`, `FR-05`–`FR-07`, `SCH-01`–`SCH-02` | Day 4 |
| **Recurring Schedules (Cron / Interval)** | Persist recurrence rules in UTC with explicit timezone and spawn/advance occurrences safely. | `FR-04`, `SCH-03`, `SCH-07`–`SCH-08` | Day 5 |
| **PostgreSQL Scheduler Loop** | Safely poll and claim due jobs (`FOR UPDATE SKIP LOCKED`), avoiding Kafka as a delayed queue. | `FR-10`, `SCH-04`–`SCH-06` | Day 6 |
| **Transactional Outbox + Kafka Relay** | Eliminate dual-write inconsistencies between PostgreSQL state transitions and Kafka dispatch events. | `FR-11`, `RET-08` | Day 7 |
| **Distributed Worker Runtime** | Consume Kafka consumer groups, validate job state/leases, run pre-registered handlers, apply timeouts, graceful shutdown. | `FR-12`, `EXE-01`–`EXE-08` | Day 8 |
| **Idempotency & Retries with Backoff** | Protect against duplicate delivery, classify errors, enforce bounded `maxAttempts` and exponential backoff with jitter. | `FR-14`, `RET-01`–`RET-04` | Day 9 |
| **DLQ & Worker Heartbeat / Lease Recovery** | Detect crashed/stale workers, recover expired leases, isolate poison pills into `DEAD_LETTERED` / Kafka DLQ. | `FR-13`, `WRK-01`–`WRK-06`, `RET-05`–`RET-06` | Day 10 |

**MVP Exit Test:** A user submits immediate, delayed, and recurring jobs; multiple schedulers/workers run safely without duplicate completions; killing Kafka temporarily loses no jobs; killing a worker mid-job triggers recovery, retry, or DLQ routing; every attempt is auditable in PostgreSQL.

---

## B. Advanced Features (Included in the 20-Day Portfolio Scope)

These features build directly on the working MVP (roughly Days 11–20 of the blueprint roadmap) to demonstrate production readiness, UX, observability, and cloud engineering:

| Feature | Engineering Value | Requirement Traceability | Planned Roadmap Area |
|---|---|---|---|
| **Redis Caching & Rate Limiting** | Short-lived read caching, API rate limiting, fast worker liveness lookup, graceful degradation if Redis restarts. | `NFR-10`, `SEC-06` | Day 11 |
| **Real-Time Updates via Socket.IO** | Push live job state changes to authorized React dashboards (with Redis adapter readiness for multi-instance APIs). | `FR-17`, `OBS-07` | Day 12 |
| **React + TypeScript Dashboard** | Job list, create/schedule forms, cancellation, execution attempt timeline, filters, DLQ/manual replay controls, admin worker & analytics views. | `FR-05`–`FR-08`, `FR-15`–`FR-16`, `WRK-07`, `RET-07` | Days 13–14 |
| **Swagger / OpenAPI + Postman Collection** | Formal versioned API contract and repeatable manual/automated API integration tests. | `FR-18` | Day 15 |
| **Prometheus + Grafana + Structured Logs** | End-to-end metrics, correlation IDs across async boundaries, operational dashboards for lag/throughput/errors/workers. | `NFR-08`, `OBS-01`–`OBS-05` | Day 16 |
| **Automated Test Suite & k6 Load Testing** | Unit/integration verification of concurrency & reliability invariants plus measured k6 benchmarks and bottleneck tuning. | `NFR-01`–`NFR-06` | Day 17 |
| **Production Dockerfiles & GitHub Actions CI** | Hardened non-root containers, automated lint/type-check/test/build pipeline on pull requests and `main`. | `NFR-09`, `NFR-11`, `SEC-09` | Day 18 |
| **Kubernetes Manifests** | Deployments, Services, ConfigMaps, Secret templates, readiness/liveness probes, and Horizontal Pod Autoscaling (HPA) for workers/API. | `NFR-01`, `NFR-02`, `NFR-11` | Day 19 |
| **AWS Deployment Blueprint / Execution & Security Review** | Cloud hosting configuration, final documentation, architecture trade-off walkthrough, and portfolio polish. | `SEC-07`, `SEC-09`, `NFR-11` | Day 20 |

---

## C. Future Enhancements (Post-Day-20 Roadmap)

These are strong, realistic next steps **outside** the initial 20-day delivery window:

- **Job Dependency Graphs (DAGs / Workflows):** Chain jobs so Job B runs only after Job A succeeds (fan-out / fan-in orchestration).
- **Multi-Tenant Organizations & Fair-Queue Quotas:** Separate workspaces, per-tenant concurrency limits, weighted fair scheduling to eliminate noisy neighbors.
- **Distributed Tracing (OpenTelemetry + Jaeger/Tempo):** Full visual span traces across API → PostgreSQL → Relay → Kafka → Worker.
- **Priority Queues & Dedicated Worker Pools:** Separate Kafka topics or worker pools for latency-sensitive vs. heavy batch jobs.
- **Automated Data Archival & Table Partitioning:** Time-based PostgreSQL partitioning and S3 archival for high-volume attempt/outbox history.
- **Advanced Calendar Scheduling:** Holiday calendars, business-day rules, and fine-grained per-schedule misfire policies (`SKIP`, `FIRE_ONCE`, `FIRE_ALL`).
- **Signed Outbound Webhooks & SDKs:** Client SDK packages (TypeScript/Python) and HMAC-signed webhook callbacks for job completion events.
- **Alertmanager Integration:** Automated Slack/email/PagerDuty alerting driven by Prometheus rules (e.g., rising DLQ depth or outbox age).
- **Change Data Capture (CDC) Outbox Relay:** Replace polling outbox relay with Debezium/PostgreSQL logical replication for ultra-low-latency streaming at very large scale.

---

## D. Explicitly Excluded Features (Out of Scope)

To maintain architectural integrity, security, and schedule discipline, the following are **intentionally excluded**:

| Excluded Feature | Reason for Exclusion |
|---|---|
| **Arbitrary User-Supplied Code Execution** | Running untrusted scripts/containers requires heavy sandboxing (e.g., Firecracker/gVisor) and creates major security risk. Workers run pre-registered typed handlers only. |
| **Using Kafka as a Delayed Job Scheduler** | Violates `AGENTS.md`. Broker sleep loops/delays break cancellation, inspection, reordering, and partition throughput. |
| **Claiming "Exactly-Once Execution" for External Effects** | Technically misleading over networks without end-to-end two-phase/idempotent contracts with every external system. We provide **at-least-once + idempotency**. |
| **Redis as Durable Source of Truth** | Violates `AGENTS.md`. Redis can lose volatile data on restart/eviction and does not replace PostgreSQL ACID guarantees. |
| **Premature Microservices Sprawl** | Splitting auth, jobs, schedules, notifications, and analytics into many separate repos/databases adds unnecessary operational overhead without portfolio benefit. |
| **Billing, Subscriptions, or Payment Processing** | Unrelated to the core distributed scheduling engineering problem. |
| **Enterprise SSO / SAML / SCIM** | Excessive auth complexity unrelated to the project's core distributed systems goals. |
| **Native Mobile Apps** | The React + TypeScript web dashboard covers all monitoring and management use cases. |
| **Custom Distributed Consensus / Raft Engine** | PostgreSQL and Kafka already solve durable storage and replicated log consensus; re-implementing consensus adds risk without value. |

---

## Scope Change Guardrails

Before adding any unscheduled feature during the 20 days, check:

1. **Does it violate `AGENTS.md` or `PROJECT_BLUEPRINT.md`?** If yes, reject or explicitly flag for approval.
2. **Is it required to prove today's acceptance criteria?** If no, log it under **Future Enhancements** instead of building it early.
3. **Does it introduce a new infrastructure component or dependency?** Require a clear justification explaining *why* existing stack tools (PostgreSQL, Kafka, Redis, Express) cannot solve it.
4. **Does it make the platform safer, more reliable, or easier to explain — or just flashier?** Favor correctness, observability, and testability over feature count.
