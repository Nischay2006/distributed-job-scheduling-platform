# Low-Level Design (LLD) — Distributed Job Scheduling & Execution Platform

**Document Status:** Day 3 Baseline  
**Aligned With:** `AGENTS.md`, `PROJECT_BLUEPRINT.md`, `docs/requirements.md`, `docs/architecture/HLD.md`, `ADR-001`–`ADR-004`  
**Scope:** Low-Level Design for the Day 3 foundation (API, auth, job CRUD, state machine, PostgreSQL/Prisma, frontend shell) plus clear integration seams for Day 4 (Scheduler, Outbox, Kafka, Workers) and Day 5 (Redis, Retries/DLQ, Heartbeats, Socket.IO).

---

## 1. Backend Module Architecture

The backend (`backend/src/`) follows the **modular monolith** pattern defined in [ADR-001](../decisions/ADR-001-architecture-style.md), keeping HTTP concerns, business logic, persistence, and future background runtimes strictly separated.

```text
backend/
├── prisma/
│   ├── schema.prisma                # PostgreSQL schema (Day 3: users, schedules, jobs, job_attempts)
│   └── migrations/                  # Versioned SQL migrations
├── src/
│   ├── config/
│   │   └── env.ts                   # Zod-validated environment configuration (fail-fast)
│   ├── db/
│   │   └── prisma.ts                # Shared PrismaClient singleton & shutdown hook
│   ├── middleware/
│   │   ├── requestId.middleware.ts  # Assigns/propagates X-Request-Id & correlationId
│   │   ├── auth.middleware.ts       # JWT verification (authenticate) & RBAC (authorize)
│   │   ├── validate.middleware.ts   # Zod body/query/params validator
│   │   └── error.middleware.ts      # Centralized error mapper + production redaction
│   ├── modules/
│   │   ├── health/                  # Liveness (/health, /healthz) & DB readiness (/readyz)
│   │   ├── auth/                    # Register, login, current user (/api/v1/auth/*)
│   │   └── jobs/                    # State machine, CRUD, cancel (/api/v1/jobs/*)
│   ├── utils/
│   │   ├── app-error.ts             # Typed HTTP operational error hierarchy
│   │   ├── async-handler.ts         # Express async error wrapper
│   │   └── logger.ts                # Structured JSON logger with field redaction
│   ├── app.ts                       # Express app factory (importable by tests)
│   └── server.ts                    # Server bootstrap + SIGINT/SIGTERM graceful shutdown
└── tests/                           # Vitest unit & Supertest API tests
```

### Layering Rule (No Circular Dependencies)
`routes -> controller -> service -> repository -> prisma`

| Layer | Responsibility | Forbidden Actions |
|---|---|---|
| **Routes** | Map HTTP verbs/paths to middleware (`authenticate`, `authorize`, `validate`) and controller methods. | Direct Prisma calls or business logic. |
| **Controllers** | Extract validated inputs and `req.user`, invoke services, format JSON responses and HTTP status codes. | Raw SQL, password hashing, state transition math. |
| **Services** | Enforce business rules, ownership checks (anti-IDOR), state machine transitions, idempotency semantics, and orchestration. | Reading `req`/`res` objects or formatting HTTP errors directly outside `AppError`. |
| **Repositories** | Encapsulate Prisma queries, transactions, conditional updates, and pagination projections. | Business policy decisions or HTTP concerns. |
| **State Machine (`job.state-machine.ts`)** | Pure, framework-free source of truth for allowed `JobStatus` transitions and cancellable states. | Database or network I/O. |

---

## 2. Frontend Structure

The frontend (`frontend/src/`) is a React + TypeScript + Vite single-page application structured for maintainability and incremental Day 5 expansion (real-time Socket.IO, live filters, DLQ/admin panels).

```text
frontend/src/
├── api/
│   ├── client.ts          # Typed fetch wrapper (VITE_API_BASE_URL, Bearer token, error normalization)
│   ├── auth.api.ts        # register, login, getMe
│   └── jobs.api.ts        # listJobs, getJob, createJob, cancelJob, checkHealth
├── components/
│   ├── Layout.tsx         # Persistent header, navigation, user session controls
│   ├── StatusBadge.tsx    # Color-coded badge for all 9 JobStatus values
│   ├── LoadingState.tsx   # Reusable loading indicator
│   └── ErrorState.tsx     # Reusable user-safe error banner with optional retry
├── context/
│   └── AuthContext.tsx    # Token + user profile state hydrated via /auth/me
├── pages/
│   ├── LoginPage.tsx
│   ├── RegisterPage.tsx
│   ├── DashboardPage.tsx  # Summary metrics shell + job table + pagination
│   ├── CreateJobPage.tsx  # Submit immediate/delayed jobs w/ idempotency key
│   └── JobDetailPage.tsx  # Job metadata, payload, cancel action, attempt history
├── types/
│   └── api.ts             # Shared TypeScript interfaces mirroring backend DTOs
├── App.tsx                # React Router routes + protected route wrapper
├── main.tsx               # Application entrypoint
└── index.css              # Minimal, clean base styles (low-effort Day 3 styling)
```

---

## 3. Job Lifecycle & State Machine Implementation

All 9 approved states from [docs/requirements.md](../requirements.md) are enforced in PostgreSQL (`JobStatus` enum) and in the pure helper `backend/src/modules/jobs/job.state-machine.ts`:

- **States:** `CREATED`, `SCHEDULED`, `QUEUED`, `RUNNING`, `COMPLETED`, `FAILED`, `RETRYING`, `CANCELLED`, `DEAD_LETTERED`.
- **Day 3 runtime transitions exercised by the API:**
  - New job submission creates directly into `SCHEDULED` (atomic creation; `CREATED` exists in the enum for multi-step or staging pipelines and future compatibility).
  - `CANCELLED` from `CREATED`, `SCHEDULED`, `QUEUED`, or `RETRYING` via **conditional atomic `updateMany`** (`WHERE id = :id AND status IN (...)`), preventing cancel-vs-claim races.
  - When status is `RUNNING`, cancellation sets `cancelRequested = true` cooperatively rather than blindly overwriting an in-flight worker commit (which Day 4 workers will honor before committing `COMPLETED`).
  - Attempts to cancel `COMPLETED`, `CANCELLED`, `DEAD_LETTERED`, or `FAILED` return `409 Conflict`.
- **Disallowed transitions enforced in code:** `COMPLETED` and `CANCELLED` have empty outbound transition lists; `DEAD_LETTERED` only allows audited transition back to `SCHEDULED` (manual replay, planned Day 5).

---

## 4. Authentication & Authorization Design

- **Human Roles:** `USER` and `ADMIN` (stored in `users.role`).
- **Password Storage:** Hashed with `bcryptjs` (cost factor `12` by default; pure JS avoids native build tool issues on Windows while providing strong salted bcrypt hashing). Never returned or logged.
- **Session Tokens:** Signed JWT (`HS256`) using `env.JWT_SECRET` (validated minimum length ≥ 32 chars in production/runtime config) with configurable expiration (`JWT_EXPIRES_IN`, default `1h`).
- **Middleware Chain:**
  1. `authenticate`: extracts `Bearer <token>`, verifies signature/expiry, attaches `req.user = { id, email, role }`. Returns `401 Unauthorized` on missing/invalid tokens.
  2. `authorize(...roles)`: checks `req.user.role` against allowed roles. Returns `403 Forbidden` otherwise.
  3. **Ownership guard (Service Layer):** `JobService` checks `job.userId === actor.id || actor.role === 'ADMIN'` on `getJob` and `cancelJob`. Returns `404` or `403` cleanly so unauthorized users cannot enumerate or mutate other users' jobs (anti-IDOR).
- **Non-Human `WORKER` Identity (Day 4 Integration Seam):** Workers will **not** log in through `/api/v1/auth/login` or appear in human `users`. They will run as internal background processes authenticating via dedicated environment-configured machine credentials / Kafka ACLs.

---

## 5. Validation & Error Handling

- **Validation:** Every request body, query string, and route param (`id` UUIDs) is validated with **Zod** via `validate.middleware.ts`:
  - Strict JSON payload size bound (Express `json({ limit: '128kb' })` + job payload serialized check ≤ 64 KB).
  - Delayed jobs must supply a valid ISO-8601 future timestamp (`scheduledAt`).
  - `maxAttempts` bounded between `1` and `10`; `timeoutSeconds` bounded between `1` and `300`.
  - Unknown/unexpected fields stripped or rejected cleanly depending on schema.
- **Consistent Error Envelope:**
  ```json
  {
    "error": {
      "code": "VALIDATION_ERROR",
      "message": "Request validation failed",
      "details": [{ "path": "scheduledAt", "message": "Must be a valid ISO timestamp in the future" }],
      "requestId": "c1f8..."
    }
  }
  ```
- **Error Mapping (`error.middleware.ts`):**
  - `AppError` subclasses → exact status code & safe message.
  - `ZodError` → `400 Bad Request` (`VALIDATION_ERROR`).
  - Prisma `P2002` (unique violation) → `409 Conflict` (or idempotent return for job `idempotencyKey` handled explicitly in `JobService`).
  - Prisma `P2025` (record not found) → `404 Not Found`.
  - Unhandled errors → `500 Internal Server Error` with generic message (stack traces logged server-side, never leaked in production).

---

## 6. Configuration & Structured Logging

- **Configuration (`config/env.ts`):** Loads `.env` via `dotenv`, validates all keys with Zod on startup, exports a typed read-only `env` object. No secret defaults are hardcoded; `.env.example` provides safe placeholders.
- **Logging (`utils/logger.ts`):** Emits single-line JSON logs containing `timestamp`, `level`, `service`, `message`, and context fields (`requestId`, `correlationId`, `userId`, `jobId`). Redacts sensitive keys (`password`, `passwordHash`, `authorization`, `token`, `jwtSecret`, `secret`) before serialization.

---

## 7. Integration Seams for Day 4 & Day 5

Day 3 intentionally avoids implementing the Scheduler, Outbox Relay, Kafka, Workers, Redis, and Socket.IO — while leaving clean seams so Day 4 slots in without refactoring:

| Future Component | Planned Day | Day 3 Seam Already Prepared |
|---|---|---|
| **Scheduler Loop** (`src/scheduler/`) | Day 4 | `jobs` has `status`, `nextRunAt`, composite index `(status, nextRunAt)`, and `schedules` table exists. |
| **Transactional Outbox** (`outbox_events`) | Day 4 | Added via a new Prisma migration (`outbox_events` table + `outbox.repository.ts`), reusing `prisma.$transaction`. |
| **Kafka Producer/Consumer** (`src/messaging/`) | Day 4 | `correlationId` is already persisted on every `Job` row for propagation into Kafka headers. |
| **Distributed Workers** (`src/worker/`) | Day 4–5 | `jobs` already includes `leaseOwner`, `leaseExpiresAt`, `fencingToken`, `cancelRequested`, `attemptCount`, `maxAttempts`, `timeoutSeconds`, and `job_attempts` table with unique `(jobId, attemptNumber)`. |
| **Redis Caching & Rate Limiting** | Day 5 | Fits cleanly as Express middleware (`rateLimit`) and repository/service cache wrapper without changing controllers. |
| **Socket.IO Real-Time Updates** | Day 5 | `server.ts` creates an explicit Node `http.Server` wrapping `app`, ready for `new Server(httpServer)`. |
| **Prometheus Metrics** | Day 7 | Mounted at `/metrics` alongside `/health`, `/healthz`, and `/readyz`. |

---

## 8. Related Documents

- [database-design.md](./database-design.md) — Tables, columns, constraints, indexes, and planned Day 4–5 migrations
- [ER-diagram.md](./ER-diagram.md) — Mermaid Entity-Relationship diagrams (Day 3 implemented vs. planned extensions)
- [api-design.md](./api-design.md) — REST endpoints, request/response schemas, status codes, and security rules
- [HLD.md](./HLD.md) — High-Level Design, scalability, and failure recovery analysis
