# REST API Design & Contracts

**Document Status:** Day 3 Baseline  
**Base Prefix:** `/api/v1` (plus root-level Kubernetes-style probe routes `/health`, `/healthz`, `/readyz`)  
**Aligned With:** `docs/requirements.md`, `docs/architecture/LLD.md`, `docs/architecture/database-design.md`

---

## 1. Conventions

- **Content Type:** `application/json`
- **Authentication:** `Authorization: Bearer <jwt>` for all protected routes.
- **Correlation / Request ID:** Client may pass `X-Request-Id` / `X-Correlation-Id`; server generates UUIDs if omitted and echoes `X-Request-Id` in responses.
- **Idempotency:** Job creation accepts optional `Idempotency-Key` header (or `idempotencyKey` body field; header takes precedence).
- **Timestamps:** ISO-8601 UTC strings (e.g., `2026-12-30T10:30:00.000Z`).
- **Standard Error Response:**
  ```json
  {
    "error": {
      "code": "STRING_ERROR_CODE",
      "message": "Human-readable safe summary",
      "details": [],
      "requestId": "uuid"
    }
  }
  ```

---

## 2. Implemented Day 3 Endpoints

### 2.1 Health & Readiness

| Method | Path | Auth | Success | Description |
|---|---|---|---|---|
| `GET` | `/health` | Public | `200` | Liveness check (process is running; no DB call). |
| `GET` | `/healthz` | Public | `200` | Alias for `/health` (Kubernetes liveness probe convention). |
| `GET` | `/api/v1/health` | Public | `200` | Versioned alias for `/health`. |
| `GET` | `/readyz` | Public | `200` / `503` | Readiness check verifying PostgreSQL connectivity (`SELECT 1`). |

Example `GET /health` → `200 OK`:
```json
{
  "status": "ok",
  "service": "job-scheduler-api",
  "environment": "development",
  "timestamp": "2026-12-29T17:20:00.000Z",
  "uptimeSeconds": 12.4
}
```

### 2.2 Authentication (`/api/v1/auth`)

| Method | Path | Auth | Status Codes | Description |
|---|---|---|---|---|
| `POST` | `/api/v1/auth/register` | Public | `201`, `400`, `409` | Register a new `USER` account and return JWT + user profile. |
| `POST` | `/api/v1/auth/login` | Public | `200`, `400`, `401`, `403` | Authenticate email/password and return JWT + user profile. |
| `GET` | `/api/v1/auth/me` | `USER` / `ADMIN` | `200`, `401` | Fetch the currently authenticated user's profile. |

`POST /api/v1/auth/register` request:
```json
{
  "email": "alice@example.com",
  "password": "StrongPassword123!",
  "fullName": "Alice Developer"
}
```
Response (`201 Created`):
```json
{
  "token": "<jwt>",
  "user": {
    "id": "uuid",
    "email": "alice@example.com",
    "fullName": "Alice Developer",
    "role": "USER",
    "isActive": true,
    "createdAt": "2026-12-29T17:20:00.000Z"
  }
}
```
*(Note: Self-registration always assigns `role: "USER"`; clients cannot escalate to `ADMIN` via the request body.)*

### 2.3 Jobs (`/api/v1/jobs`)

All job routes require `Authorization: Bearer <jwt>`. `USER` sees/mutates **only their own jobs**; `ADMIN` can inspect/cancel across all users.

| Method | Path | Auth | Status Codes | Description |
|---|---|---|---|---|
| `POST` | `/api/v1/jobs` | `USER` / `ADMIN` | `201`, `200` (idempotent replay), `400`, `401` | Create an `IMMEDIATE` or `DELAYED` job (`status: SCHEDULED`). |
| `GET` | `/api/v1/jobs` | `USER` / `ADMIN` | `200`, `400`, `401` | List jobs with filtering (`status`, `jobType`), sorting, and pagination (`page`, `limit`). |
| `GET` | `/api/v1/jobs/:id` | `USER` (own) / `ADMIN` | `200`, `400`, `401`, `404` | Retrieve job details including chronological `attempts` history. |
| `POST` | `/api/v1/jobs/:id/cancel` | `USER` (own) / `ADMIN` | `200`, `400`, `401`, `404`, `409` | Cancel eligible job (`CREATED`, `SCHEDULED`, `QUEUED`, `RETRYING`) or flag cooperative cancel on `RUNNING`. |

`POST /api/v1/jobs` request:
```json
{
  "jobType": "email.send",
  "payload": { "to": "bob@example.com", "template": "welcome" },
  "scheduleType": "DELAYED",
  "scheduledAt": "2026-12-30T10:00:00.000Z",
  "priority": 1,
  "maxAttempts": 3,
  "timeoutSeconds": 30,
  "idempotencyKey": "welcome-bob-001"
}
```
Validation rules:
- `jobType`: non-empty string (`1–100` chars), alphanumeric + `.`, `_`, `-`.
- `payload`: JSON object (`≤ 64 KB` serialized).
- `scheduleType`: `IMMEDIATE` or `DELAYED` *(Day 4/5 enables recurring schedule creation endpoint; `RECURRING` enum exists in DB)*.
- `scheduledAt`: required ISO-8601 future timestamp when `scheduleType === "DELAYED"`; omitted (defaults to `now()`) when `IMMEDIATE`.
- `maxAttempts`: integer `1–10` (default `3`).
- `timeoutSeconds`: integer `1–300` (default `30`).
- `idempotencyKey`: optional string `1–128` chars (also accepted via `Idempotency-Key` header).

Response (`201 Created`, or `200 OK` if duplicate `idempotencyKey` for the same user already exists):
```json
{
  "job": {
    "id": "uuid",
    "userId": "uuid",
    "scheduleId": null,
    "jobType": "email.send",
    "payload": { "to": "bob@example.com", "template": "welcome" },
    "status": "SCHEDULED",
    "scheduleType": "DELAYED",
    "priority": 1,
    "idempotencyKey": "welcome-bob-001",
    "correlationId": "uuid",
    "scheduledAt": "2026-12-30T10:00:00.000Z",
    "nextRunAt": "2026-12-30T10:00:00.000Z",
    "attemptCount": 0,
    "maxAttempts": 3,
    "timeoutSeconds": 30,
    "cancelRequested": false,
    "createdAt": "2026-12-29T17:20:00.000Z",
    "updatedAt": "2026-12-29T17:20:00.000Z"
  },
  "idempotentReplay": false
}
```

`GET /api/v1/jobs?status=SCHEDULED&jobType=email.send&page=1&limit=20` response (`200 OK`):
```json
{
  "data": [],
  "pagination": {
    "page": 1,
    "limit": 20,
    "total": 0,
    "totalPages": 0
  }
}
```

`POST /api/v1/jobs/:id/cancel` response (`200 OK`):
- If job was `CREATED`/`SCHEDULED`/`QUEUED`/`RETRYING`: transitioned atomically to `CANCELLED`, returns `{ job, cooperativeCancellation: false }`.
- If job was `RUNNING`: sets `cancelRequested = true`, returns `{ job, cooperativeCancellation: true }`.
- If job was `COMPLETED`/`CANCELLED`/`FAILED`/`DEAD_LETTERED`: returns `409 Conflict` (`INVALID_STATE_TRANSITION`).

---

## 3. Implemented Day 5 Endpoints

| Method | Path | Auth | Status Codes | Description |
|---|---|---|---|---|
| `GET` | `/api/v1/jobs/:id/status` | `USER` (own) / `ADMIN` | `200`, `401`, `404` | Cached lightweight status lookup (Redis read-through with PostgreSQL fallback; returns `source: "cache" | "database"`). |
| `GET` | `/api/v1/dlq` | `USER` (own) / `ADMIN` | `200`, `401` | List dead-lettered job entries (`page`, `limit`, `includeReplayed=true|false`). |
| `POST` | `/api/v1/jobs/:id/replay` | `USER` (own) / `ADMIN` | `200`, `400`, `401`, `404`, `409` | Atomically replay a `DEAD_LETTERED` job back to `SCHEDULED`, extending `maxAttempts` while preserving all prior `job_attempts`. Supports `Idempotency-Key` header. |
| `GET` | `/metrics` | Internal / Public (dev) | `200` | Prometheus text exposition metrics (`http_requests_total`, `jobs_by_status`, `outbox_pending_count`, `dlq_active_count`, `redis_up`, `socketio_connected_clients`, etc.). |

`GET /readyz` now reports:
```json
{
  "status": "ready",
  "service": "job-scheduler-api",
  "checks": {
    "database": "up",
    "redis": "up",
    "kafka": "up"
  },
  "timestamp": "2026-12-31T08:00:00.000Z"
}
```
*(API remains `200` with `status: "degraded"` when Redis is degraded or Kafka is unreachable as long as PostgreSQL is `up`, returning `503` only when PostgreSQL is down.)*

**Socket.IO Events (Authenticated via `auth.token` or `Bearer` header):**
- `job:updated` — emitted strictly to rooms `user:<ownerId>` and `role:ADMIN`:
  ```json
  {
    "jobId": "uuid",
    "jobType": "sms.send",
    "status": "COMPLETED",
    "attemptCount": 1,
    "maxAttempts": 3,
    "correlationId": "uuid",
    "timestamp": "2026-12-31T08:00:05.000Z"
  }
  ```

---

## 4. Planned Future Endpoints (Days 6–7)

| Planned Day | Endpoint | Purpose |
|---|---|---|
| Day 6–7 | `POST /api/v1/schedules`, `GET /api/v1/schedules`, `POST /api/v1/schedules/:id/pause`, `/resume` | Manage recurring cron/interval schedules |
| Day 6–7 | `GET /api/v1/admin/workers`, `GET /api/v1/admin/analytics`, `PATCH /api/v1/admin/users/:id/*` | `ADMIN` fleet & user management |
| Day 7 | `GET /api/v1/docs` | Swagger / OpenAPI UI |
