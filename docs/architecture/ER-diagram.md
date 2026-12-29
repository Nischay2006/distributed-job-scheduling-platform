# Entity-Relationship (ER) Diagram

**Document Status:** Day 3 Baseline  
**Aligned With:** `docs/architecture/database-design.md`, `backend/prisma/schema.prisma`

---

## 1. Day 3 Implemented Schema (Initial Prisma Migration)

```mermaid
erDiagram
    USERS ||--o{ JOBS : owns
    USERS ||--o{ SCHEDULES : owns
    SCHEDULES ||--o{ JOBS : generates
    JOBS ||--o{ JOB_ATTEMPTS : records

    USERS {
        uuid id PK
        string email UK
        string password_hash
        string full_name
        user_role role
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    SCHEDULES {
        uuid id PK
        uuid user_id FK
        string name
        string job_type
        jsonb payload
        string cron_expression
        int interval_seconds
        string timezone
        schedule_status status
        timestamptz next_run_at
        timestamptz last_run_at
        int max_attempts
        timestamptz created_at
        timestamptz updated_at
    }

    JOBS {
        uuid id PK
        uuid user_id FK
        uuid schedule_id FK
        string job_type
        jsonb payload
        job_status status
        schedule_type schedule_type
        int priority
        string idempotency_key
        string correlation_id
        timestamptz scheduled_at
        timestamptz next_run_at
        int attempt_count
        int max_attempts
        int timeout_seconds
        string lease_owner
        timestamptz lease_expires_at
        int fencing_token
        int version
        boolean cancel_requested
        string last_error
        jsonb result_summary
        timestamptz completed_at
        timestamptz cancelled_at
        timestamptz created_at
        timestamptz updated_at
    }

    JOB_ATTEMPTS {
        uuid id PK
        uuid job_id FK
        int attempt_number
        string worker_id
        int fencing_token
        attempt_status status
        timestamptz started_at
        timestamptz finished_at
        int duration_ms
        string error_code
        string error_message
        jsonb result_summary
        timestamptz created_at
    }
```

### Cardinality & Key Constraints
- **1 `USER` → 0..N `JOBS`:** Every job belongs to an owning human user (`jobs.user_id`). Deleting users with jobs is restricted (`ON DELETE RESTRICT`).
- **1 `USER` → 0..N `SCHEDULES`:** Every recurring schedule rule belongs to an owning user.
- **0..1 `SCHEDULE` → 0..N `JOBS`:** A one-off immediate/delayed job has `schedule_id = NULL`; a recurring job occurrence links back to its parent rule.
- **1 `JOB` → 0..N `JOB_ATTEMPTS`:** Each execution try creates a uniquely numbered attempt (`UNIQUE(job_id, attempt_number)`).
- **Idempotency Constraint:** `UNIQUE(user_id, idempotency_key)` on `JOBS` (multiple `NULL` keys permitted by PostgreSQL).

---

## 2. Planned Day 4–5 Schema Extensions (Design Preview Only)

These tables are **not** included in the Day 3 Prisma migration yet. They show how the schema expands cleanly without breaking Day 3 tables.

```mermaid
erDiagram
    JOBS ||--o{ OUTBOX_EVENTS : emits_via_tx
    JOBS ||--o| DLQ_ENTRIES : quarantined_in
    WORKERS ||--o{ JOB_ATTEMPTS : executes

    OUTBOX_EVENTS {
        uuid id PK
        string aggregate_type
        uuid aggregate_id FK
        string topic
        string partition_key
        string event_type
        jsonb payload
        string correlation_id
        int attempts
        string last_error
        timestamptz created_at
        timestamptz published_at
    }

    WORKERS {
        string worker_id PK
        string hostname
        jsonb supported_job_types
        int max_concurrency
        int active_jobs
        string status
        timestamptz last_heartbeat_at
        timestamptz started_at
    }

    DLQ_ENTRIES {
        uuid id PK
        uuid job_id FK
        string reason_code
        string error_summary
        jsonb snapshot
        timestamptz quarantined_at
        timestamptz replayed_at
        uuid replayed_by
    }
```

> **Note:** `WORKERS` is intentionally **not** connected to `USERS` because workers are non-human background processes with isolated machine identities.
