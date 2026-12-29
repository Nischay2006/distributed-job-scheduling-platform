# Distributed Job Scheduling & Execution Platform

A distributed platform designed to schedule, manage, and execute jobs reliably using distributed workers, asynchronous messaging, and scalable infrastructure.

## Project Status

Currently in Day 3: Low-Level Design (LLD) and Project Foundation (7-day revised roadmap).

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
- [docs/architecture/api-design.md](./docs/architecture/api-design.md) — REST API contracts & validation rules
- ADRs: [ADR-001](./docs/decisions/ADR-001-architecture-style.md), [ADR-002](./docs/decisions/ADR-002-message-broker.md), [ADR-003](./docs/decisions/ADR-003-primary-database.md), [ADR-004](./docs/decisions/ADR-004-job-delivery-semantics.md)

## Local Setup (Day 3 Foundation)

1. Copy environment templates:
   ```powershell
   Copy-Item .env.example .env
   Copy-Item backend\.env.example backend\.env
   Copy-Item frontend\.env.example frontend\.env
   ```
2. Replace placeholder passwords and `JWT_SECRET` (at least 32 characters) in `.env` and `backend\.env`.
3. Start with Docker Compose:
   ```powershell
   docker compose up --build
   ```
   - Backend API: `http://localhost:4000` (`/health`, `/readyz`, `/api/v1/*`)
   - Frontend Dashboard: `http://localhost:5173`
   - PostgreSQL: `localhost:5432`

## Planned Technology Stack

- Frontend: React, TypeScript
- Backend: Node.js, Express, TypeScript
- Database: PostgreSQL, Prisma
- Message Broker: Apache Kafka
- Cache: Redis
- Infrastructure: Docker, Kubernetes, AWS
- Monitoring: Prometheus, Grafana