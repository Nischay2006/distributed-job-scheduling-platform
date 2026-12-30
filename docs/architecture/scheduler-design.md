# Scheduler Design & Stale Lease Recovery

**Document Status:** Day 4 Implementation  
**Source Code:** `backend/src/scheduler.server.ts`, `backend/src/scheduler/scheduler.service.ts`  
**Aligned With:** `AGENTS.md`, `docs/architecture/HLD.md`, `ADR-002`, `ADR-003`

---

## 1. Responsibilities

The **Scheduler** is a separately runnable Node.js + TypeScript process responsible strictly for:
1. Polling **PostgreSQL** for due `SCHEDULED` jobs (`next_run_at <= NOW()` and `cancel_requested = false`).
2. Atomically claiming due jobs using `SELECT ... FOR UPDATE SKIP LOCKED` so multiple scheduler replicas do not double-claim the same job.
3. Moving each claimed job to `QUEUED` and inserting a `JOB_READY` row into `outbox_events` in the **exact same database transaction**.
4. Running a lightweight **lease recovery sweeper** (enabled via `ENABLE_RECOVERY_SWEEPER=true`) to detect jobs stuck in `RUNNING` past `lease_expires_at` after worker crashes.

The Scheduler **never executes jobs directly** and **never uses in-memory `setTimeout` timers** as the source of truth for due times.

---

## 2. Scheduler Polling and Job Claiming Diagram

```mermaid
flowchart TD
    TICK["Scheduler Poll Tick\n(SCHEDULER_POLL_INTERVAL_MS)"] --> TX["Begin PostgreSQL Transaction"]
    TX --> SELECT["SELECT id, job_type, correlation_id, scheduled_at\nFROM jobs\nWHERE status = 'SCHEDULED'\n  AND next_run_at <= NOW()\n  AND cancel_requested = false\nORDER BY priority DESC, next_run_at ASC\nLIMIT batchSize\nFOR UPDATE SKIP LOCKED"]
    SELECT --> EMPTY{"Any rows?"}
    EMPTY -->|"No"| ROLL["Commit / End (debug log)"]
    EMPTY -->|"Yes"| LOOP["For each locked job row"]
    LOOP --> UPD["UPDATE jobs SET status = 'QUEUED',\nversion = version + 1"]
    UPD --> OUT["INSERT INTO outbox_events\n(topic: job.dispatch, key: job.id,\nevent_type: JOB_READY, status: PENDING)"]
    OUT --> COMMIT["COMMIT Transaction\n(State + Outbox are atomic)"]
```

---

## 3. Basic Worker Crash Recovery Diagram

```mermaid
flowchart TD
    SWEEP["Recovery Sweeper Tick\n(RECOVERY_POLL_INTERVAL_MS)"] --> QUERY["SELECT jobs WHERE status = 'RUNNING'\nAND lease_expires_at <= NOW()\nFOR UPDATE SKIP LOCKED"]
    QUERY --> ATT["UPDATE job_attempts\nSET status = 'TIMED_OUT',\nerror_code = 'LEASE_EXPIRED'"]
    ATT --> CHECK{"cancel_requested?"}
    CHECK -->|"Yes"| CANCEL["UPDATE jobs SET status = 'CANCELLED',\nlease cleared, fencing_token + 1"]
    CHECK -->|"No"| BUDGET{"attempt_count < max_attempts?"}
    BUDGET -->|"Yes"| RETRY["Compute bounded backoff delay\nUPDATE jobs SET status = 'SCHEDULED',\nnext_run_at = NOW() + delay,\nlease cleared, fencing_token + 1"]
    BUDGET -->|"No"| FAIL["UPDATE jobs SET status = 'FAILED',\nlease cleared, fencing_token + 1"]
    RETRY --> ZOMBIE["If old worker wakes up later,\nits stale fencing_token write is rejected"]
```

### How Ownership, Expiry & Zombie Protection Work
- **Ownership recorded on:** `jobs.lease_owner` (worker ID) + `jobs.fencing_token` (monotonic integer incremented on every claim and recovery).
- **Expiry determined by:** PostgreSQL database clock (`NOW() >= lease_expires_at`), avoiding clock skew across containers.
- **Responsible process:** Scheduler recovery sweeper loop (`recoverExpiredLeases`).
- **Zombie protection:** Every worker finalization checks `status = 'RUNNING' AND lease_owner = workerId AND fencing_token = claimedToken`. Once recovery increments `fencing_token`, any late write from the crashed/paused worker is discarded safely.

### Current Limitations (Day 4 Baseline vs. Day 5)
- **No active mid-execution heartbeats yet:** If a legitimate job takes longer than `WORKER_LEASE_MS` (default `60s`), recovery could treat it as expired and re-schedule it (risking duplicate external execution). Day 5 adds active heartbeats/lease renewals and Redis liveness visibility.
- **No Dead Letter Queue (`DEAD_LETTERED`) yet:** Exhausted jobs currently transition to `FAILED` (Day 5 adds `DEAD_LETTERED`, Kafka DLQ routing, jitter, and audited manual replay).

---

## 4. Design Decisions & Trade-Offs

- **Polling PostgreSQL vs. Kafka delays:** Polling uses a composite index `(status, next_run_at)` and keeps cancellation/rescheduling instant and relational. Trade-off: small polling interval delay (`~2s` default) and periodic DB read load.
- **`FOR UPDATE SKIP LOCKED` vs. leader election:** Multiple schedulers work concurrently without a single leader bottleneck or split-brain failover delay. Trade-off: requires targeted parameterized `$queryRaw` SQL with explicit Postgres enum/UUID casts inside `prisma.$transaction`.
