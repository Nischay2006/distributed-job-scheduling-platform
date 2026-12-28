# ADR-004: At-Least-Once Delivery and Idempotent Processing

**Status:** Accepted (Day 2 HLD Baseline)  
**Date:** 2026-12-28  
**Related Docs:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/architecture/HLD.md`

---

## Context

In any distributed system spanning HTTP clients, PostgreSQL, an Outbox Relay, Apache Kafka, Workers, and external downstream APIs, network timeouts and process crashes can occur at *any* line of code:
- A client may retry `POST /api/v1/jobs` after a dropped HTTP response.
- The Outbox Relay may crash after Kafka ACKs a message but before PostgreSQL sets `published_at = now()`.
- A worker may finish running a job and crash before committing its Kafka consumer offset.
- A worker may stall past its lease timeout, causing another worker to reclaim the job.

We must choose honest, technically sound delivery and processing semantics.

## Decision

The platform adopts **at-least-once delivery combined with idempotent state processing**:

1. **API Submission Idempotency:** Optional client `Idempotency-Key` enforced by a PostgreSQL unique constraint (`(userId, idempotencyKey)`).
2. **At-Least-Once Dispatch Pipeline:** Outbox Relay retries unpublished rows until Kafka ACKs (`acks=all`). Workers disable auto-commit and commit Kafka offsets only **after** PostgreSQL durably persists the outcome (or idempotent skip).
3. **Guarded Worker Execution:** Conditional transitions (`WHERE status = 'QUEUED'`), lease ownership, and monotonic **fencing tokens** guarantee that duplicate Kafka deliveries or waking zombie workers cannot corrupt `COMPLETED`, `CANCELLED`, or newly claimed jobs.
4. **Honest External Side-Effect Contract:** We **explicitly do NOT claim exactly-once execution** for arbitrary external side effects over networks. Downstream handlers/targets performing irreversible actions (payments, emails, webhooks) must accept idempotency keys or tolerate occasional duplicate calls.

## Alternatives Considered

### Alternative 1: At-Most-Once Delivery (Fire-and-Forget)
Publish without outbox/retries, or commit Kafka offsets immediately upon receiving a message before running the job.
- **Why rejected:** Any worker crash or Kafka outage silently drops accepted jobs forever — violating our core reliability objectives (`NFR-03`, `NFR-04`).

### Alternative 2: Claiming "Exactly-Once Execution" End-to-End
Attempt to promise every job runs *literally once*, even against external HTTP services.
- **Why rejected:** Technically impossible across arbitrary external systems that do not participate in a shared atomic transaction or two-phase commit (and Kafka's "exactly-once semantics" only apply inside Kafka-to-Kafka stream topologies, not arbitrary HTTP calls or external PostgreSQL writes). Violates `AGENTS.md`.

### Alternative 3: Distributed Two-Phase Commit (2PC / XA Transactions)
Coordinate PostgreSQL, Kafka, and downstream services under a global distributed transaction coordinator.
- **Why rejected:** Extremely brittle, high latency, poor availability when any participant stalls, and unsupported by typical third-party HTTP APIs.

## Advantages

- **Zero silent job drops from broker/process crashes:** Outbox + manual offset commits ensure uncompleted work is redelivered and recovered.
- **Internally consistent job state:** Unique constraints, state-machine guards, and fencing tokens keep PostgreSQL state accurate despite duplicate messages.
- **Simple, provable engineering:** Easier to implement, reason about, and test under chaos/fault injection than brittle 2PC protocols.
- **Transparent reliability contract:** Clearly distinguishes broker delivery guarantees from external side-effect guarantees.

## Disadvantages

- **Duplicate messages must be expected everywhere:** Every consumer and state transition must be written defensively assuming redelivery *will* happen.
- **Small risk of duplicate external execution:** If a worker finishes calling an external API and crashes before committing `COMPLETED` in PostgreSQL, a retry can invoke that external API twice unless the external API is idempotent.
- **Slightly more DB work:** Every execution requires conditional claim and fenced commit round-trips to PostgreSQL.

## Trade-Offs

- **No lost jobs vs. possible duplicate attempts:** At-least-once intentionally chooses *"might execute twice on a rare crash"* over *"silently disappears on a crash,"* then shrinks the duplicate window through PostgreSQL idempotency checks and fencing tokens.
- **Engineering honesty vs. marketing claims:** Calling the system "at-least-once with idempotent processing" is less flashy than saying "exactly-once," but it is technically rigorous and reflects how real production platforms (Stripe, Uber, Temporal) are engineered.
