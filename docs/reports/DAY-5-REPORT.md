# Day 5 Report — Reliability, Distributed Coordination & Real-Time Monitoring

**Date:** 2026-12-31  
**Milestone:** Day 5 (Revised 7-Day Roadmap)  
**Verification Notice:** Shell execution in this agent environment failed (`exec: "c:\\Users\\NISCHAY\\Desktop\\job_scheduling\\powershell": executable file not found in %PATH%`). Therefore, **no** `npm install`, `prisma generate`, `prisma migrate deploy`, `typecheck`, `build`, unit/integration tests, or Docker commands were executed inside this environment. All results below reflect code completed and statically audited — runtime verification commands are provided at the end.

---

## 1. Features Implemented

1. **Redis Integration (`ioredis`):**
   - Added `redis:7-alpine` with AOF persistence (`redisdata` volume) and healthcheck to `docker-compose.yml`.
   - Added resilient connection management (`lazyConnect`, `enableOfflineQueue: false`, bounded retry backoff, throttled error logging) and graceful shutdown.
   - Added `JobStatusCache` (TTL-based ephemeral cache for `job:status:<id>` + invalidation hooks after every authoritative DB transition) and optional short-TTL worker presence keys (`worker:heartbeat:<workerId>`).
   - Added cached `GET /api/v1/jobs/:id/status` endpoint returning `source: "cache" | "database"`.
   - Extended `GET /readyz` to report `database`, `redis` (`up` / `degraded` / `disabled`), and `kafka` (`up` / `down`). API stays `200` (`degraded`) when Redis degrades while PostgreSQL is `up`, returning `503` only when PostgreSQL is down.
2. **Worker Heartbeat & Lease Renewal:**
   - Added `LeaseHeartbeatManager` running periodic renewals while handlers execute, guarded by an `inFlight` flag to prevent overlapping ticks.
   - Renews leases **exclusively in PostgreSQL** using `WHERE id = $id::uuid AND status = 'RUNNING'::"job_status" AND lease_owner = $workerId AND fencing_token = $token`.
   - Immediately stops heartbeating if renewal returns `false` (lost lease / reclaimed by recovery sweeper), logs warning, and increments `worker_heartbeat_lost_lease_total`.
   - Guaranteed `heartbeat.stop()` inside `finally` and `stopAllHeartbeats()` during worker graceful shutdown.
3. **Exponential Retry Backoff with Bounded Jitter:**
   - Extracted pure `computeRetryDelayMs()` into `backend/src/utils/retry.ts` with configurable `RETRY_JITTER_RATIO` (default `0.25`) and injectable `randomFn` for deterministic tests.
   - Preserves `maxAttempts`, retryable vs. non-retryable classification, and durable `next_run_at` scheduling in PostgreSQL.
4. **Dead Letter Queue (`job.dlq`) & Safe Manual Replay:**
   - Provisioned Kafka topics `job.status` and `job.dlq` alongside `job.dispatch`.
   - Added `dlq_entries` table and incremental migration `20261231000000_add_dlq_entries`.
   - Non-retryable failures, exhausted retries, and exhausted expired leases atomically transition jobs to `DEAD_LETTERED`, insert `dlq_entries`, and enqueue `JOB_DEAD_LETTERED` (`job.dlq`) + `JOB_STATUS_CHANGED` (`job.status`) outbox events in **one PostgreSQL transaction**.
   - Added authenticated `GET /api/v1/dlq` (ownership-filtered) and `POST /api/v1/jobs/:id/replay` (`SELECT ... FOR UPDATE` row lock, `Idempotency-Key` support, preserves all `job_attempts` history by extending `maxAttempts`).
5. **Socket.IO Real-Time Dashboard:**
   - Integrated `Socket.IO` into the Express `http.Server` with JWT authentication handshake (`auth.token` or `Bearer` header).
   - Isolated rooms: `user:<userId>` (all users) and `role:ADMIN` (admins). No global broadcast of private job updates.
   - Added Kafka `job.status` consumer bridge (`status-event-bridge.ts`) so status changes from Scheduler, Outbox, and Workers reach connected browsers live.
   - Added `socket.io-client` to React frontend (`RealtimeContext`, `Live`/`Reconnecting`/`Offline` badge, live `DashboardPage` & `JobDetailPage`, refetch-on-reconnect, and new `/dlq` page with manual replay).
6. **Observability & Metrics:**
   - Added dependency-free Prometheus text-format registry (`backend/src/observability/metrics.ts`) serving `GET /metrics` on API (`:4000`) plus optional metrics HTTP servers on Scheduler (`:9101`), Outbox (`:9102`), and Worker (`:9103`).
   - Tracks HTTP requests, job executions/completions/retries/dead-letters, heartbeat renewals/errors/lost-leases, outbox published/failed, cache hits/misses/errors/invalidations, DLQ replays, active Socket.IO clients, Redis health, and live PostgreSQL counts (`jobs_by_status`, `outbox_pending_count`, `dlq_active_count`).

---

## 2. Architecture Decisions

- **PostgreSQL remains authoritative:** Redis stores only ephemeral TTL caches and presence hints; Socket.IO pushes only ephemeral UI hints (clients refetch REST state on reconnect).
- **DLQ via Transactional Outbox:** A job is marked `DEAD_LETTERED` only inside the same PostgreSQL transaction that writes its `dlq_entries` row and `job.dlq` outbox row — preventing lost DLQ events during broker outages.
- **Replay preserves history:** Manual replay extends `maxAttempts` instead of deleting or resetting `attemptCount`, keeping `(job_id, attempt_number)` uniqueness and audit history intact.
- **Dependency-free Prometheus registry:** Avoided adding `prom-client` for Day 5 simplicity while exposing standard `text/plain; version=0.0.4` metrics compatible with Day 7 Prometheus/Grafana scraping.
- **Multi-instance Socket.IO trade-off:** Single-replica Socket.IO works cleanly today without requiring `@socket.io/redis-adapter` (documented as a limitation below for multi-API scaling).

---

## 3. Files Created and Modified

- **Backend created:**
  - `backend/src/config/redis-env.ts`
  - `backend/src/cache/redis.client.ts`, `backend/src/cache/job-status-cache.ts`
  - `backend/src/utils/retry.ts`
  - `backend/src/observability/metrics.ts`
  - `backend/src/worker/lease-heartbeat.ts`
  - `backend/src/outbox/outbox-events.ts`
  - `backend/src/modules/dlq/{dlq.schemas.ts, dlq.service.ts, dlq.controller.ts, dlq.routes.ts}`
  - `backend/src/realtime/{socket.server.ts, status-event-bridge.ts}`
  - `backend/prisma/migrations/20261231000000_add_dlq_entries/migration.sql`
  - Tests: `backend/tests/{retry.test.ts, redis-cache.test.ts, lease-heartbeat.test.ts, socket-auth.test.ts}`
- **Backend modified:**
  - `backend/package.json`, `backend/prisma/schema.prisma`, `backend/.env.example`
  - `backend/src/config/{kafka-env.ts, runtime-env.ts}`
  - `backend/src/messaging/{events.ts, kafka.admin.ts}`
  - `backend/src/outbox/outbox-publisher.service.ts`
  - `backend/src/scheduler/scheduler.service.ts`
  - `backend/src/worker/worker.service.ts`
  - `backend/src/modules/jobs/{job.repository.ts, job.service.ts, job.controller.ts, job.routes.ts}`
  - `backend/src/modules/health/health.controller.ts`
  - `backend/src/app.ts`, `backend/src/server.ts`, `backend/src/scheduler.server.ts`, `backend/src/outbox-publisher.server.ts`, `backend/src/worker.server.ts`
  - Tests: `backend/tests/health.test.ts`, `backend/tests/integration/pipeline.integration.test.ts`
- **Frontend created:**
  - `frontend/src/realtime/socket.ts`
  - `frontend/src/context/RealtimeContext.tsx`
  - `frontend/src/pages/DlqPage.tsx`
- **Frontend modified:**
  - `frontend/package.json`, `frontend/.env.example`, `frontend/src/types/api.ts`, `frontend/src/api/jobs.api.ts`, `frontend/src/components/Layout.tsx`, `frontend/src/App.tsx`, `frontend/src/pages/{DashboardPage.tsx, JobDetailPage.tsx}`
- **Root & Docs modified/created:**
  - `docker-compose.yml`, `.env.example`, `README.md`
  - `docs/architecture/api-design.md`, `docs/decisions/ADR-002-message-broker.md`, `docs/decisions/ADR-003-primary-database.md`, `docs/reports/DAY-5-REPORT.md`

---

## 4. Dependencies Added (Pending Local `npm install`)

- **Backend:** `ioredis` (`^5.4.2`) for Redis client; `socket.io` (`^4.8.1`) for real-time WebSocket server.
- **Frontend:** `socket.io-client` (`^4.8.1`) for authenticated Socket.IO client with reconnection.

---

## 5. Database Schema / Migration Changes

Added model `DlqEntry` (`dlq_entries`) via incremental migration `20261231000000_add_dlq_entries`:
- Links to `jobs.id` (`ON DELETE CASCADE`) and optional `users.id` (`ON DELETE SET NULL` for `replayed_by_user_id`).
- Unique `(job_id, replay_idempotency_key)` (allows multiple `NULL`s in PostgreSQL).
- Indexes on `(job_id, quarantined_at)` and `(replayed_at, quarantined_at)`.
- Prior Day 3 (`20261229000000_init`) and Day 4 (`20261230000000_add_outbox_events`) migrations remain untouched.

---

## 6. API Endpoints Added or Changed

- Added `GET /api/v1/jobs/:id/status` (Redis read-through cache, PG fallback, ownership-checked).
- Added `GET /api/v1/dlq` (list dead-lettered entries, ownership-checked).
- Added `POST /api/v1/jobs/:id/replay` (atomic idempotent replay preserving attempt history).
- Added `GET /metrics` (Prometheus exposition format).
- Extended `GET /readyz` to include `redis` and `kafka` checks alongside `database`.
- Added authenticated Socket.IO event `job:updated` scoped to `user:<id>` and `role:ADMIN`.

---

## 7. Docker Changes

- Added `redis:7-alpine` with AOF persistence (`redisdata` volume) and `redis-cli ping` healthcheck.
- Added `REDIS_*`, `KAFKA_JOB_STATUS_TOPIC`, `KAFKA_JOB_DLQ_TOPIC`, `RETRY_JITTER_RATIO`, `WORKER_HEARTBEAT_INTERVAL_MS`, and `METRICS_PORT` env vars across services.
- Passed `VITE_SOCKET_URL` build arg to `frontend`.
- Preserved `pgdata`, `kafkadata`, PostgreSQL credentials, and the Apache Kafka 3.9.0 `KAFKA-18281` fix (`hostname: kafka`, `CONTROLLER://kafka:29093`).

---

## 8. Tests Executed and Actual Results

- **Executed in this environment:** **None** (blocked by shell `%PATH%` error).
- **New/updated test files ready to run locally:**
  - Unit: `retry.test.ts`, `redis-cache.test.ts`, `lease-heartbeat.test.ts`, `socket-auth.test.ts`, updated `health.test.ts`.
  - Integration (Postgres + Kafka): updated `pipeline.integration.test.ts` covering `DEAD_LETTERED` + `dlq_entries` + `job.dlq` outbox, concurrent replay prevention, fencing-token lease renewal, and exhausted expired-lease dead-lettering.

---

## 9. Known Limitations

1. **Multi-replica Socket.IO adapter not installed yet:** When scaling API to 2+ replicas (Day 6+), `@socket.io/redis-adapter` should be added so socket events bridge across API pods.
2. **Background process metrics not exposed to host ports:** Scheduler (`9101`), Outbox (`9102`), and Worker (`9103`) listen inside the Docker network for Day 7 Prometheus scraping (no host port publishing to keep `--scale` conflict-free).
3. **No Redis rate-limiting middleware yet:** Day 5 prioritized Redis caching, presence, and graceful degradation.
4. **Recurring cron schedule loop not yet active:** `schedules` schema exists; automated cron spawning remains deferred.
5. **Local verification required:** Lockfiles, migrations, unit/integration tests, and Docker rebuild must be executed locally.

---

## 10. Security Considerations

- Socket.IO requires verified JWT before joining any room; private updates emit strictly to `user:<ownerId>` and `role:ADMIN`.
- DLQ listing and replay enforce ownership checks (`404` on cross-user access to avoid ID enumeration).
- `scheduler`, `outbox-publisher`, and `worker` continue running without `JWT_SECRET`.
- Logs exclude raw payloads, passwords, tokens, and secrets.
- No hardcoded credentials; all placeholders live in `.env.example`.

---

## 11. Suggested Git Commit Message

```text
feat: add Day 5 Redis cache, lease heartbeats, jittered retries, DLQ replay, and Socket.IO updates
```

---

## 12. Day 5 Acceptance Criteria Status

| Area | Implementation Status | Runtime Verification |
|---|---|---|
| Redis client, caching, TTL, invalidation, graceful failure | **Implemented** | Pending local run |
| Worker heartbeat & fencing-protected lease renewal | **Implemented** | Pending local run |
| Exponential retry backoff with bounded jitter | **Implemented** | Pending local run |
| DLQ (`job.dlq`), transactional outbox, list & replay APIs | **Implemented** | Pending local run |
| Socket.IO auth, room isolation & live React UI (+ `/dlq`) | **Implemented** | Pending local run |
| Metrics, health checks, logs, Compose, docs & ADRs | **Implemented** | Pending local run |
| Unit & integration tests written | **Implemented** | Pending local execution |
