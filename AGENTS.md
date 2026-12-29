# AGENTS.md — Project-Wide Engineering Rules

This document is the permanent source of truth for engineering rules, architectural constraints, and agent behavior across the **Distributed Job Scheduling & Execution Platform** project.

Read both `AGENTS.md` and `PROJECT_BLUEPRINT.md` before starting any new day's work.

---

## 1. Project Context & Agent Responsibility

- **Project:** Distributed Job Scheduling & Execution Platform.
- **Purpose:** A 7-day advanced portfolio engineering project *(revised from the original 20-day plan)* demonstrating backend engineering, system design, distributed systems, cloud infrastructure, DevOps, reliability, and scalability.
- **Roadmap:** Follow the revised **7-day roadmap** in `PROJECT_BLUEPRINT.md`. **Day 1** (Requirements Engineering & Project Foundation) and **Day 2** (High-Level Design / HLD) are completed.
- **Workflow:** The user provides one focused daily task prompt at a time. **Each daily prompt is authoritative for its implementation scope.** Execute only that day's scope while strictly adhering to this file and `PROJECT_BLUEPRINT.md`.
- **Goal:** Build a well-structured, tested, documented, and explainable engineering project — not merely a working demo.

---

## 2. Architectural Rules (Non-Negotiable)

- **PostgreSQL is the source of truth** for jobs, schedules, execution attempts, state transitions, and outbox events.
- **Kafka handles asynchronous event processing** (job dispatch, status/audit events, decoupled execution pipelines).
- **Kafka is NOT the delayed job scheduler.** Do not rely on Kafka delays/sleep loops to decide when future jobs run.
- **The scheduler determines when jobs become due** by querying/claiming due jobs from PostgreSQL safely.
- **Redis handles appropriate caching and coordination** (e.g., short-lived caches, rate limiting, lightweight locks/leases or pub/sub adapters where justified) — never as the durable source of truth for job state.
- **Design for duplicate message delivery** (at-least-once semantics across broker and network boundaries).
- **Use idempotency where necessary** (idempotency keys, conditional state transitions, unique constraints, deduplication records).
- **Handle worker failures and recovery** (heartbeats/leases, visibility/claim timeouts, bounded retries with backoff, dead-letter handling).
- **Use database transactions where appropriate** to keep state changes atomic.
- **Consider the transactional outbox pattern** for reliable event publishing (eliminating dual-write inconsistencies between PostgreSQL and Kafka).
- **Avoid unnecessary microservices.** Prefer clear modular boundaries within a well-organized codebase.
- **Never claim exactly-once execution** without a technically justified end-to-end implementation.

---

## 3. Development Behavior

1. Work only on the current day's scope.
2. Do not silently skip roadmap milestones.
3. Inspect existing code before modifying it.
4. Reuse existing implementations where appropriate.
5. Do not duplicate functionality.
6. Maintain consistent naming and architecture.
7. Use TypeScript consistently.
8. Write maintainable, modular code.
9. Add tests for important functionality.
10. Run relevant tests after implementation.
11. Fix errors introduced by your changes.
12. Update documentation when architecture changes.
13. Never hardcode credentials or secrets.
14. Use environment variables and provide safe examples (`.env.example`).
15. Avoid unnecessary dependencies.
16. Never delete existing work without permission.
17. Do not introduce unrelated features.
18. Do not claim tests or deployments succeeded unless actually verified.

---

## 4. Educational Requirement

This project is built to understand real-world engineering concepts. For every important architectural decision:

- Explain **what** is being implemented.
- Explain **why** the technology or pattern is being used.
- Explain **alternatives** where relevant.
- Explain important **trade-offs**.
- Identify **real-world failure scenarios** and how the design mitigates them.

Never dump large amounts of code without explaining the design and reasoning.

---

## 5. Scope Control

- Do not start future-day implementation early.
- If a required dependency or tool is missing, explain it clearly before proceeding.
- If a task conflicts with the permanent architecture, flag the conflict before proceeding.
- If an action is destructive or carries significant cost or security implications, request explicit user permission first.

---

## 6. Git Rules

- Keep the `main` branch stable.
- Make meaningful daily commits.
- Never force-push.
- Never overwrite unrelated user changes.
- Never commit secrets, credentials, or `.env` files.
- Keep `.env.example` updated whenever environment variables change.

---

## 7. Daily Completion Report Format

At the end of every day's work, include all 9 sections:

1. **What was implemented**
2. **Files created or modified**
3. **Architecture or technical decisions**
4. **Commands and dependencies used**
5. **Tests executed and actual results**
6. **Outstanding issues**
7. **Git commit message suggestion**
8. **Whether the day's acceptance criteria passed**
9. **Exact recommended next step**
