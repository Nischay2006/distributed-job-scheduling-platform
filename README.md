# Distributed Job Scheduling & Execution Platform

A distributed platform designed to schedule, manage, and execute jobs reliably using distributed workers, asynchronous messaging, and scalable infrastructure.

## Project Status

Currently in Day 2: High-Level Design (HLD) and Architecture Decisions.

## Documentation

- [AGENTS.md](./AGENTS.md) — Engineering rules & non-negotiable architectural invariants
- [PROJECT_BLUEPRINT.md](./PROJECT_BLUEPRINT.md) — Vision, tech stack & 20-day roadmap
- [docs/requirements.md](./docs/requirements.md) — Requirements, roles, lifecycle & NFR targets
- [docs/glossary.md](./docs/glossary.md) — Distributed systems terminology guide
- [docs/project-scope.md](./docs/project-scope.md) — MVP, advanced, future & excluded scope
- [docs/architecture/HLD.md](./docs/architecture/HLD.md) — High-Level Design & failure/scalability analysis
- [docs/architecture/system-context.md](./docs/architecture/system-context.md) — System context & container diagrams
- [docs/architecture/data-flow.md](./docs/architecture/data-flow.md) — Component interaction, job & recovery flows
- ADRs: [ADR-001](./docs/decisions/ADR-001-architecture-style.md), [ADR-002](./docs/decisions/ADR-002-message-broker.md), [ADR-003](./docs/decisions/ADR-003-primary-database.md), [ADR-004](./docs/decisions/ADR-004-job-delivery-semantics.md)

## Planned Technology Stack

- Frontend: React, TypeScript
- Backend: Node.js, Express, TypeScript
- Database: PostgreSQL, Prisma
- Message Broker: Apache Kafka
- Cache: Redis
- Infrastructure: Docker, Kubernetes, AWS
- Monitoring: Prometheus, Grafana