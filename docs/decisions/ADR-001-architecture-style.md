# ADR-001: Modular Monolith with Separately Deployable Background Processes

**Status:** Accepted (Day 2 HLD Baseline)  
**Date:** 2026-12-28  
**Related Docs:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/architecture/HLD.md`

---

## Context

The Distributed Job Scheduling & Execution Platform has several distinct runtime responsibilities:
- Serving low-latency HTTP REST APIs and WebSocket (Socket.IO) connections.
- Periodically polling PostgreSQL for due jobs, sweeping expired leases, and relaying transactional outbox events to Kafka.
- Consuming Kafka dispatch events and executing potentially slow or failing background tasks.

A key early decision is how to structure the codebase and deployment units so the project remains maintainable, testable, and scalable without introducing unnecessary operational complexity.

## Decision

We will build the backend as a **modular monolith in TypeScript** with strict internal module boundaries, compiled from one codebase, and launched as **separately deployable runtime processes**:

1. **API Process** (Express REST API + Socket.IO Gateway)
2. **Scheduler & Outbox Relay Process** (due-job polling, lease recovery sweeper, Kafka relay)
3. **Worker Process** (Kafka dispatch consumer, task handler registry, heartbeats)

The React + TypeScript frontend remains a separate client package/directory.

*(Whether the Outbox Relay stays inside the Scheduler process or splits into a fourth entrypoint can be revisited on Day 7 without rewriting domain logic.)*

## Alternatives Considered

### Alternative 1: Full Microservices Architecture
Separate repositories/services for Auth, Users, Jobs, Schedules, Scheduler, Outbox Relay, Worker, DLQ, and Notifications.
- **Why rejected:** For a single-developer 20-day project, premature microservices multiply network failure modes, distributed tracing burden, CI/CD pipelines, schema coupling, and boilerplate — distracting from the actual distributed scheduling problem. Violates `AGENTS.md` ("Avoid unnecessary microservices").

### Alternative 2: Single Monolithic Runtime Process
Run the Express API, scheduler loop, outbox relay, and job workers all inside a single Node.js event loop and container.
- **Why rejected:** CPU-heavy or hung jobs block API requests; you cannot scale workers independently of the API; deploying a UI/API fix kills in-flight jobs; a crash in a worker handler takes down the entire HTTP API.

### Alternative 3: Serverless Functions (e.g., AWS Lambda) for Workers
Trigger jobs through managed serverless handlers.
- **Why rejected:** Does not demonstrate Kafka consumer groups, long-lived worker heartbeats, graceful shutdown, lease management, or Kubernetes worker autoscaling — all core goals of this project.

## Advantages

- **Zero code duplication:** Domain types, validation schemas, Prisma client/models, and the Job State Machine live in one shared core layer.
- **Independent scaling & blast-radius isolation:** Workers can scale to many pods while API stays fast and isolated from heavy background jobs.
- **Simple refactoring:** Module boundaries can evolve cleanly before any service extraction is ever warranted.
- **Single CI/CD pipeline & easier local dev:** Easy to build, type-check, test, and run in Docker Compose.
- **Atomic transactions stay simple:** API, Scheduler, and Workers share one authoritative PostgreSQL schema without fragile distributed transactions across separate service DBs.

## Disadvantages

- **Shared database coupling:** All runtime roles access the same PostgreSQL instance/schema, requiring disciplined module access and bounded connection pools.
- **Potential accidental imports:** Without lint/review discipline, a developer could accidentally import worker logic inside an API route handler.
- **Coordinated schema migrations:** Rolling updates across API, Scheduler, and Workers must keep database schema changes backward-compatible (expand-and-contract pattern).

## Trade-Offs

- **Simplicity vs. strict physical isolation:** We trade separate per-service databases and polyglot autonomy (which we do not need) for strong transactional consistency, faster iteration, and clearer end-to-end correctness.
- **Process count vs. operational overhead:** Running 3 backend process types (`API`, `Scheduler`, `Worker`) adds slightly more Docker/Kubernetes configuration than 1 monolith, in exchange for realistic production isolation and independent horizontal scaling.
