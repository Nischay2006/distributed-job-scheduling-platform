# Distributed Job Scheduling & Execution Platform

A distributed platform designed to schedule, manage, and execute jobs reliably using distributed workers, asynchronous messaging, and scalable infrastructure.

## Project Status

Currently in Day 5: Reliability, Redis Caching, Heartbeats, DLQ, and Real-Time Socket.IO Monitoring (7-day revised roadmap).

## Documentation

- [AGENTS.md](./AGENTS.md) — Engineering rules & non-negotiable architectural invariants
- [PROJECT_BLUEPRINT.md](./PROJECT_BLUEPRINT.md) — Vision, tech stack & revised 7-day roadmap
- [docs/requirements.md](./docs/requirements.md) — Requirements, roles, lifecycle & NFR targets
- [docs/glossary.md](./docs/glossary.md) — Distributed systems terminology guide
- [docs/project-scope.md](./docs/project-scope.md) — MVP, advanced, future & excluded scope
- [docs/architecture/HLD.md](./docs/architecture/HLD.md) — High-Level Design & failure/scalability analysis
- [docs/architecture/system-context.md](./docs/architecture/system-context.md) — System context & container diagrams
- [docs/architecture/data-flow.md](./docs/architecture/data-flow.md) — Component interaction, job & recovery flows
- [docs/architecture/LLD.md](./docs/architecture/LLD.md) — Low-Level Design & module structure
- [docs/architecture/database-design.md](./docs/architecture/database-design.md) — PostgreSQL schema, constraints & indexes
- [docs/architecture/ER-diagram.md](./docs/architecture/ER-diagram.md) — Mermaid ER diagrams
- [docs/architecture/api-design.md](./docs/architecture/api-design.md) — REST API contracts, Socket.IO events & validation rules
- [docs/architecture/scheduler-design.md](./docs/architecture/scheduler-design.md) — Scheduler polling, `SKIP LOCKED`, lease recovery
- [docs/architecture/transactional-outbox.md](./docs/architecture/transactional-outbox.md) — Transactional Outbox & relay publisher
- [docs/architecture/kafka-integration.md](./docs/architecture/kafka-integration.md) — Kafka KRaft config, topics, partitioning & consumer groups
- [docs/architecture/worker-execution.md](./docs/architecture/worker-execution.md) — Worker runtime, handler registry, idempotency & offsets
- [docs/reports/DAY-5-REPORT.md](./docs/reports/DAY-5-REPORT.md) — Day 5 implementation report & limitations
- ADRs: [ADR-001](./docs/decisions/ADR-001-architecture-style.md), [ADR-002](./docs/decisions/ADR-002-message-broker.md), [ADR-003](./docs/decisions/ADR-003-primary-database.md), [ADR-004](./docs/decisions/ADR-004-job-delivery-semantics.md)

## Local Setup (Day 5 Full Platform)

1. Copy environment templates:
   ```powershell
   Copy-Item .env.example .env
   Copy-Item backend\.env.example backend\.env
   Copy-Item frontend\.env.example frontend\.env
   ```
2. Replace placeholder passwords and `JWT_SECRET` (at least 32 characters) in `.env` and `backend\.env`.
3. Install updated npm dependencies locally (for tests/typecheck/IDE):
   ```powershell
   cd backend; npm install; npx prisma generate
   cd ..\frontend; npm install
   cd ..
   ```
4. Start the full local stack (PostgreSQL, Redis 7, Kafka KRaft, API + Socket.IO, Scheduler, Outbox Publisher, Worker, Frontend):
   ```powershell
   docker compose up -d --build
   ```
   Scale multiple workers or schedulers cleanly (without deleting volumes):
   ```powershell
   docker compose up -d --scale scheduler=2 --scale worker=3
   ```
   - Backend API + Socket.IO + `/metrics`: `http://localhost:4000` (`/health`, `/readyz`, `/metrics`, `/api/v1/*`)
   - Frontend Dashboard (incl. live updates & `/dlq`): `http://localhost:5173`
   - PostgreSQL: `localhost:5432`
   - Redis 7: `localhost:6379`
   - Kafka (`apache/kafka:3.9.0` KRaft): `localhost:9092` (internal: `kafka:29092`)
   - Background Prometheus scrape ports (inside Compose network): Scheduler `:9101`, Outbox `:9102`, Worker `:9103`

### Running Processes Individually (Host Dev Mode)
Start infra first (`docker compose up -d postgres redis kafka`), then run in separate terminals inside `backend/`:
```powershell
npm run dev            # API + Socket.IO server
npm run dev:scheduler  # Scheduler + lease recovery sweeper
npm run dev:outbox     # Transactional Outbox -> Kafka publisher
npm run dev:worker     # Distributed Kafka job worker (with lease heartbeats)
```

### Running Day 4 & Day 5 Integration Tests (PowerShell)
```powershell
cd backend
$env:RUN_INTEGRATION_TESTS="true"
$env:DATABASE_URL="postgresql://postgres:<your-password>@localhost:5432/job_scheduler?schema=public"
$env:KAFKA_BROKERS="localhost:9092"
$env:REDIS_URL="redis://localhost:6379"
npx vitest run tests/integration
```

## Planned Technology Stack

- Frontend: React, TypeScript
- Backend: Node.js, Express, TypeScript
- Database: PostgreSQL, Prisma
- Message Broker: Apache Kafka
- Cache: Redis
- Infrastructure: Docker, Kubernetes, AWS
- Monitoring: Prometheus, Grafana