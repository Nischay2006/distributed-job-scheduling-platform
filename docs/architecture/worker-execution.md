# Distributed Worker Execution & Idempotency

**Document Status:** Day 4 Implementation  
**Source Code:** `backend/src/worker.server.ts`, `backend/src/worker/worker.service.ts`, `backend/src/worker/handler.registry.ts`  
**Aligned With:** `AGENTS.md`, `ADR-004`, `docs/architecture/scheduler-design.md`

---

## 1. Execution Principles

1. **PostgreSQL is authoritative:** Workers never trust the Kafka payload as current job state — every event triggers an atomic conditional claim against PostgreSQL.
2. **Pre-registered handler registry only:** Arbitrary user-supplied JavaScript or shell execution is forbidden. Built-in Day 4 handlers:
   - `report.generate` — deterministic report-generation simulation with SHA-256 checksum.
   - `email.send` — deterministic email stub (fails non-retryably on invalid recipient).
   - `job.fail_test` — deterministic failure/flaky test handler for verifying attempt records and recovery.
3. **Commit offset after durable claim/skip — NOT after arbitrarily long task execution:** Once PostgreSQL durably records `status = 'RUNNING'`, `lease_owner`, `lease_expires_at`, `fencing_token`, and the `job_attempts` row, the worker commits the Kafka offset so long-running jobs do not trigger consumer-group rebalances (`max.poll.interval.ms`). If the worker crashes afterward, the Scheduler's lease recovery sweeper recovers the job.
4. **If PostgreSQL is unreachable during claim:** The error throws **before** `commitOffset()`, so Kafka does not acknowledge the event prematurely.
5. **No unjustified exactly-once claim:** Inside PostgreSQL, conditional claims and fencing tokens enforce single active ownership per attempt. External side effects remain **at-least-once** unless downstream systems support idempotency keys.

---

## 2. Worker Execution Lifecycle Diagram

```mermaid
flowchart TD
    MSG["Consume JOB_READY message\n(autoCommit: false)"] --> VAL{"Valid JSON & Zod schema?"}
    VAL -->|"No"| BAD["Log error safely\n(no raw payload)\nCommit offset & continue"]
    VAL -->|"Yes"| CLAIM["Begin PG TX:\nUPDATE jobs SET status='RUNNING',\nattempt_count+1, lease_owner,\nlease_expires_at, fencing_token+1\nWHERE id=:jobId AND status='QUEUED'\nAND cancel_requested=false\n+ INSERT job_attempts (RUNNING)"]
    CLAIM --> OK{"Claim succeeded?"}
    OK -->|"No (duplicate / cancelled / active)"| SKIP["Log skip reason\nCommit Kafka offset (no-op)"]
    OK -->|"DB Error"| ERR["Do NOT commit offset\nLet Kafka retry / rebalance"]
    OK -->|"Yes"| ACK["Commit Kafka offset\n(job ownership is now durable in PG)"]
    ACK --> RUN["Run registered handler\nwith bounded timeout_seconds"]
    RUN --> OUT{"Outcome?"}
    OUT -->|"Success"| FIN_OK["Fenced PG update:\nif cancel_requested -> CANCELLED\nelse -> COMPLETED + resultSummary"]
    OUT -->|"Retryable error / timeout\n& attempts < maxAttempts"| FIN_RETRY["Fenced PG update:\nattempt -> FAILED/TIMED_OUT\njob -> SCHEDULED (backoff next_run_at)"]
    OUT -->|"Non-retryable or exhausted"| FIN_FAIL["Fenced PG update:\nattempt -> FAILED/TIMED_OUT\njob -> FAILED"]
```

*(Note on retry transition: Day 4 atomically moves a retryable `RUNNING` job back to `SCHEDULED` with a future `next_run_at` inside a single DB transaction rather than parking an idle `RETRYING` row. Day 5 adds jittered backoff policies, heartbeats, and `DEAD_LETTERED`/DLQ routing.)*

---

## 3. Duplicate Message Handling Diagram

```mermaid
sequenceDiagram
    autonumber
    participant Kafka as Apache Kafka
    participant WA as Worker A
    participant WB as Worker B
    participant PG as PostgreSQL

    Note over Kafka,PG: Scenario: Same JOB_READY event delivered twice or concurrently
    Kafka-->>WA: Event (jobId: J1)
    Kafka-->>WB: Duplicate Event (jobId: J1)

    par Concurrent Atomic Claim
        WA->>PG: UPDATE jobs SET status='RUNNING', fencing_token=1 WHERE id=J1 AND status='QUEUED'
        WB->>PG: UPDATE jobs SET status='RUNNING', fencing_token=1 WHERE id=J1 AND status='QUEUED'
    end

    PG-->>WA: 1 row updated (CLAIMED + Attempt #1 created)
    PG-->>WB: 0 rows updated (status is already RUNNING)

    WB->>Kafka: Commit offset (idempotent skip)
    WA->>Kafka: Commit offset (durable claim recorded)
    WA->>WA: Execute handler once
    WA->>PG: Fenced update -> COMPLETED (fencing_token=1)
```

---

## 4. Concurrency & Graceful Shutdown Notes

- **Fencing check on every terminal write:** Worker verifies `status === 'RUNNING' && leaseOwner === this.workerId && fencingToken === claimedToken`. If a recovery sweeper already reclaimed the job and bumped `fencingToken`, the waking worker's stale write is discarded.
- **Cooperative cancellation:** If `cancelRequested` became `true` while executing, the worker records `CANCELLED` rather than overwriting with `COMPLETED`.
- **Graceful shutdown (`SIGINT`/`SIGTERM`):** Stops polling Kafka, disconnects consumer cleanly, and disconnects Prisma. Any job left unfinished in `RUNNING` is recovered after `WORKER_LEASE_MS` by the Scheduler recovery sweeper.
- **Log hygiene:** Workers log `workerId`, `jobId`, `jobType`, `eventId`, `attemptId`, `attemptNumber`, `fencingToken`, `correlationId`, `status`, and `durationMs` — never raw job payloads or secrets.
