# Database Design — PostgreSQL & Prisma

**Document Status:** Day 3 Baseline  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `ADR-003`, `docs/architecture/LLD.md`  
**Source of Truth:** PostgreSQL 16 (accessed via Prisma ORM + targeted parameterized SQL in Day 4 for `FOR UPDATE SKIP LOCKED`).

---

## 1. Design Principles

1. **PostgreSQL is the durable source of truth** for users, schedules, jobs, and execution attempts.
2. **UUID primary keys** prevent sequential ID enumeration (reducing IDOR exposure) and allow safe distributed generation.
3. **UTC everywhere:** Every timestamp uses PostgreSQL `TIMESTAMPTZ` (`@db.Timestamptz(3)`). Recurring schedules additionally store an explicit IANA `timezone` string (default `'UTC'`).
4. **Job occurrences separated from recurring rules:** `schedules` defines *recurrence rules*, while `jobs` represents individual *executable occurrences*.
5. **Defensive concurrency columns:** `version`, `fencing_token`, `lease_owner`, `lease_expires_at`, and `cancel_requested` are modeled upfront so Day 4 workers and Day 5 lease recovery require minimal schema churn.
6. **Lean Day 3 scope:** Only tables required for Day 3 (`users`, `schedules`, `jobs`, `job_attempts`) are created in the initial migration. Day 4/5 tables (`outbox_events`, `workers`, `dlq_entries`) are documented below as planned next migrations.

---

## 2. Enums

| Enum | Values | Notes |
|---|---|---|
| `user_role` | `USER`, `ADMIN` | Human principals only. `WORKER` is a non-human machine identity. |
| `job_status` | `CREATED`, `SCHEDULED`, `QUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, `RETRYING`, `CANCELLED`, `DEAD_LETTERED` | Matches Day 1 lifecycle specification in `docs/requirements.md`. |
| `schedule_type` | `IMMEDIATE`, `DELAYED`, `RECURRING` | Distinguishes submission mode for validation and UI display. |
| `schedule_status` | `ACTIVE`, `PAUSED`, `COMPLETED`, `CANCELLED` | Lifecycle of parent recurring schedule rules. |
| `attempt_status` | `RUNNING`, `COMPLETED`, `FAILED`, `TIMED_OUT`, `CANCELLED` | Outcome of one individual worker execution try. |

---

## 3. Day 3 Tables (Implemented in Initial Migration)

### 3.1 `users`
Stores authenticated human accounts (`USER`, `ADMIN`).

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `id` | `UUID` | PK, default `gen_random_uuid()` | Unique user identifier |
| `email` | `VARCHAR(255)` | `NOT NULL`, `UNIQUE` | Normalized lowercase login identifier |
| `password_hash` | `TEXT` | `NOT NULL` | Salted bcrypt hash (`bcryptjs`) |
| `full_name` | `VARCHAR(120)` | `NOT NULL` | Display name |
| `role` | `user_role` | `NOT NULL`, default `'USER'` | Authorization role |
| `is_active` | `BOOLEAN` | `NOT NULL`, default `true` | Supports admin suspension without deleting history |
| `created_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Record creation timestamp |
| `updated_at` | `TIMESTAMPTZ(3)` | `NOT NULL` | Last update timestamp |

### 3.2 `schedules`
Stores recurring schedule definitions (schema ready Day 3; scheduler advancement logic arrives Day 4).

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `id` | `UUID` | PK | Schedule identifier |
| `user_id` | `UUID` | `NOT NULL`, FK → `users.id` (`ON DELETE RESTRICT`) | Owning human user |
| `name` | `VARCHAR(160)` | `NOT NULL` | Human-readable schedule name |
| `job_type` | `VARCHAR(100)` | `NOT NULL` | Pre-registered handler type |
| `payload` | `JSONB` | `NOT NULL` | Validated handler input template |
| `cron_expression` | `VARCHAR(100)` | Nullable | Cron expression (when cron-based) |
| `interval_seconds` | `INTEGER` | Nullable | Fixed interval seconds (when interval-based) |
| `timezone` | `VARCHAR(64)` | `NOT NULL`, default `'UTC'` | IANA timezone for recurrence calculation |
| `status` | `schedule_status` | `NOT NULL`, default `'ACTIVE'` | Schedule control state |
| `next_run_at` | `TIMESTAMPTZ(3)` | Nullable | Next due occurrence in UTC |
| `last_run_at` | `TIMESTAMPTZ(3)` | Nullable | Last spawned occurrence timestamp |
| `max_attempts` | `INTEGER` | `NOT NULL`, default `3` | Retry budget copied to generated jobs |
| `created_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ(3)` | `NOT NULL` | Last update timestamp |

**Indexes:**
- `idx_schedules_status_next_run_at` on `(status, next_run_at)` — supports Day 4 due-schedule lookup.
- `idx_schedules_user_id_created_at` on `(user_id, created_at)` — supports user dashboard listing.

### 3.3 `jobs`
Represents a single executable job occurrence (the core entity of the platform).

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `id` | `UUID` | PK | Job identifier |
| `user_id` | `UUID` | `NOT NULL`, FK → `users.id` (`ON DELETE RESTRICT`) | Owning human user |
| `schedule_id` | `UUID` | Nullable, FK → `schedules.id` (`ON DELETE SET NULL`) | Parent recurring rule (if spawned from one) |
| `job_type` | `VARCHAR(100)` | `NOT NULL` | Pre-registered handler identifier |
| `payload` | `JSONB` | `NOT NULL` | Job input data (bounded ≤ 64 KB at API layer) |
| `status` | `job_status` | `NOT NULL`, default `'SCHEDULED'` | Authoritative lifecycle state |
| `schedule_type` | `schedule_type` | `NOT NULL`, default `'IMMEDIATE'` | `IMMEDIATE`, `DELAYED`, or `RECURRING` |
| `priority` | `INTEGER` | `NOT NULL`, default `0` | Optional scheduling priority hint |
| `idempotency_key` | `VARCHAR(128)` | Nullable | Client-provided deduplication key |
| `correlation_id` | `VARCHAR(64)` | `NOT NULL` | End-to-end trace ID propagated into Day 4 Kafka/logs |
| `scheduled_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Requested execution timestamp (UTC) |
| `next_run_at` | `TIMESTAMPTZ(3)` | Nullable | Next eligible scheduler claim time (UTC) |
| `attempt_count` | `INTEGER` | `NOT NULL`, default `0` | Completed/started attempts count |
| `max_attempts` | `INTEGER` | `NOT NULL`, default `3` | Retry ceiling (1–10) |
| `timeout_seconds` | `INTEGER` | `NOT NULL`, default `30` | Execution timeout budget (1–300 s) |
| `lease_owner` | `VARCHAR(128)` | Nullable | Active worker ID holding execution lease (Day 4+) |
| `lease_expires_at` | `TIMESTAMPTZ(3)` | Nullable | Expiration time for crash recovery (Day 4+) |
| `fencing_token` | `INTEGER` | `NOT NULL`, default `0` | Monotonically incremented per claim to block zombie workers |
| `version` | `INTEGER` | `NOT NULL`, default `1` | Optimistic concurrency counter |
| `cancel_requested` | `BOOLEAN` | `NOT NULL`, default `false` | Cooperative cancel flag for `RUNNING` jobs |
| `last_error` | `TEXT` | Nullable | Sanitized summary of most recent failure |
| `result_summary` | `JSONB` | Nullable | Bounded, redacted summary from final attempt |
| `completed_at` | `TIMESTAMPTZ(3)` | Nullable | Completion timestamp |
| `cancelled_at` | `TIMESTAMPTZ(3)` | Nullable | Cancellation timestamp |
| `created_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Creation timestamp |
| `updated_at` | `TIMESTAMPTZ(3)` | `NOT NULL` | Last modification timestamp |

**Unique Constraints & Indexes:**
- `uq_jobs_user_id_idempotency_key` on `(user_id, idempotency_key)` — deduplicates retried submissions per user. *(PostgreSQL treats `NULL` values as distinct, so multiple jobs without an idempotency key are allowed.)*
- `idx_jobs_status_next_run_at` on `(status, next_run_at)` — critical index for Day 4 scheduler `SELECT ... FOR UPDATE SKIP LOCKED` polling.
- `idx_jobs_user_id_created_at` on `(user_id, created_at)` — fast paginated dashboard queries.
- `idx_jobs_status_lease_expires_at` on `(status, lease_expires_at)` — critical index for Day 5 expired-lease recovery sweeping.
- `idx_jobs_schedule_id` on `(schedule_id)` — lookup jobs generated by a schedule.

### 3.4 `job_attempts`
Immutable/auditable history of each worker execution try for a job.

| Column | Type | Constraints | Purpose |
|---|---|---|---|
| `id` | `UUID` | PK | Attempt identifier |
| `job_id` | `UUID` | `NOT NULL`, FK → `jobs.id` (`ON DELETE CASCADE`) | Parent job |
| `attempt_number` | `INTEGER` | `NOT NULL` | Sequential try number (`1, 2, ...`) |
| `worker_id` | `VARCHAR(128)` | Nullable | Non-human worker identifier executing this try |
| `fencing_token` | `INTEGER` | `NOT NULL`, default `0` | Fencing token assigned when this attempt claimed the lease |
| `status` | `attempt_status` | `NOT NULL`, default `'RUNNING'` | Outcome of this attempt |
| `started_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Attempt start timestamp |
| `finished_at` | `TIMESTAMPTZ(3)` | Nullable | Attempt end timestamp |
| `duration_ms` | `INTEGER` | Nullable | Execution duration in milliseconds |
| `error_code` | `VARCHAR(64)` | Nullable | Normalized error classification |
| `error_message` | `TEXT` | Nullable | Sanitized error summary |
| `result_summary` | `JSONB` | Nullable | Bounded result summary |
| `created_at` | `TIMESTAMPTZ(3)` | `NOT NULL`, default `now()` | Record creation timestamp |

**Unique Constraints & Indexes:**
- `uq_job_attempts_job_id_attempt_number` on `(job_id, attempt_number)` — prevents duplicate attempt numbering during race conditions.
- `idx_job_attempts_job_id_started_at` on `(job_id, started_at)` — ordered attempt timeline on job detail view.

---

## 4. Planned Future Tables (NOT in Day 3 Migration)

Per the Day 3 scope constraint, the following tables will be introduced via incremental Prisma migrations on Days 4–5:

- **`outbox_events` (Day 4):** `id`, `aggregate_type`, `aggregate_id`, `topic`, `partition_key`, `event_type`, `payload` (`JSONB`), `correlation_id`, `attempts`, `last_error`, `created_at`, `published_at`. Partial/composite index on `(published_at, created_at)` for fast Outbox Relay polling.
- **`workers` (Day 5):** `worker_id` (PK), `hostname`, `supported_job_types` (`JSONB`), `max_concurrency`, `active_jobs`, `status`, `last_heartbeat_at`, `started_at`. Tracks worker fleet visibility for `ADMIN` views.
- **`audit_logs` / `dlq_entries` (Day 5):** Records dead-letter metadata, failure snapshots, and audited manual replay actions.

---

## 5. Why `ON DELETE RESTRICT` on `users`?

Deleting a human account must not silently erase historical execution attempts and job audit records. Admin suspension uses `is_active = false` instead of hard deletion.
