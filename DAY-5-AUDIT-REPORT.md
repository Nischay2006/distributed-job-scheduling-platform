# Day 5 Read-Only Audit Report

**Audit Mode:** Strictly READ-ONLY (no files modified, no dependencies installed, no migrations run, no Docker volumes touched, no credentials changed).  
**Runtime Inspection Note:** Shell execution inside this agent environment failed (`exec: "c:\\Users\\NISCHAY\\Desktop\\job_scheduling\\powershell": executable file not found in %PATH%`). Therefore, **no live container (`docker compose ps`, `docker compose logs`, DB table query, or HTTP endpoint probe) could be verified directly from this tool.** Every finding below is backed by direct inspection of source code, compiled `dist/` artifacts, `node_modules/`, Prisma schema/migrations, Dockerfiles, and `docker-compose.yml`.

---

## Executive Verdict

- **Is the Day 5 implementation incomplete in source code?** **No — all core Day 5 features are implemented in `backend/src/`, `frontend/src/`, `backend/prisma/`, and `backend/dist/`.**
- **Why does the running backend report only 2 Prisma migrations?** **Docker is almost certainly running an outdated Day 4 image** built *before* `20261231000000_add_dlq_entries` and the Day 5 source files were added (and because `backend/Dockerfile` copies `prisma/` and `src/` at image-build time with no bind mounts in `docker-compose.yml`).
- **Are host dependencies & host build present?** **Yes** — `backend/node_modules/ioredis` (`5.11.1`), `backend/node_modules/socket.io` (`4.8.4`), `frontend/node_modules/socket.io-client` (`4.8.4`), `backend/package-lock.json`, and compiled Day 5 files in `backend/dist/` all exist on disk.

---

## 1. Feature-by-Feature Implementation Status

| # | Feature Area | Source Code Status | Host `dist/` / Deps | Runtime Verified? | Notes / Caveats |
|---|---|---|---|---|---|
| 1 | **Redis Integration** (`ioredis`, cache, TTL, invalidation, graceful failure, health) | **Implemented** | `ioredis@5.11.1` + `dist/cache/redis.client.js` present | **No** | Never used as durable job authority; `/readyz` stays `200 degraded` if Redis is down while PostgreSQL is `up`. |
| 2 | **Worker Heartbeat & PostgreSQL Lease Renewal** | **Implemented** | `dist/worker/lease-heartbeat.js` present | **No** | Authoritative PG update checks `id`, `status = 'RUNNING'`, `lease_owner`, and `fencing_token`. Does **not** abort an already-running JS handler via `AbortSignal` on lost lease (stale final DB commit is still rejected by fencing). |
| 3 | **Exponential Retry Backoff with Jitter** | **Implemented** | Compiled in `dist/` | **No** | Pure `computeRetryDelayMs()` in `backend/src/utils/retry.ts` with bounded symmetric jitter (`RETRY_JITTER_RATIO`, default `0.25`) and injectable `randomFn`. |
| 4 | **DLQ Prisma Model & Migration** | **Implemented** | `dlq_entries` migration file exists on disk | **No** | **3** migration folders exist on disk; running container reporting **2** indicates a stale image (see Section 5). |
| 5 | **Kafka Topics (`job.dispatch`, `job.status`, `job.dlq`)** | **Implemented** | `kafkajs@2.2.4` present | **No** | Provisioned via `ensureTopicsExist()` using `getDefaultTopicSpecs()` on `outbox-publisher`, `worker`, and API status bridge startup (when `KAFKA_PROVISION_TOPICS=true`). |
| 6 | **DLQ Outbox, List API & Manual Replay API** | **Implemented** | `dist/modules/dlq/dlq.service.js` present | **No** | Atomic `DEAD_LETTERED` + `dlq_entries` + `job.dlq` outbox + `job.status` outbox inside one DB tx. Replay uses `SELECT ... FOR UPDATE`, optional `Idempotency-Key`, and extends `maxAttempts` without deleting `job_attempts`. |
| 7 | **Socket.IO Server & JWT Auth** | **Implemented** | `socket.io@4.8.4` + `dist/realtime/socket.server.js` present | **No** | Authenticates `auth.token` or `Bearer` header; scopes emits to `user:<id>` and `role:ADMIN`. Single-instance only (no `@socket.io/redis-adapter`). |
| 8 | **Frontend Real-Time & DLQ UI** | **Implemented** | `socket.io-client@4.8.4` present | **No** | `RealtimeContext`, `Live`/`Reconnecting`/`Offline` badge, live `DashboardPage`/`JobDetailPage`, refetch-on-reconnect, and `/dlq` page. `frontend/Dockerfile` is missing `ARG VITE_SOCKET_URL` (see Section 4). |
| 9 | **Prometheus Metrics & Health Visibility** | **Implemented** | `dist/observability/metrics.js` present | **No** | Dependency-free Prometheus exposition at API `GET /metrics` (`:4000`) plus background HTTP ports (`9101`/`9102`/`9103`) inside the Docker network (not published to host). |
| 10 | **Worker & Scheduler Using Day 5 Code** | **Implemented in source & `dist/`** | Present on host | **No** | Running Docker containers may still use an outdated Day 4 image until rebuilt together. |

---

## 2. Exact Files and Code Locations Audited

### Redis Integration
- `backend/src/config/redis-env.ts` — Zod config (`REDIS_ENABLED`, `REDIS_URL`, `REDIS_KEY_PREFIX`, `REDIS_CACHE_TTL_SECONDS`, `REDIS_CONNECT_TIMEOUT_MS`).
- `backend/src/cache/redis.client.ts` — `getRedisClient()`, `connectRedis()`, `checkRedisHealth()`, `disconnectRedis()`. Uses `lazyConnect: true`, `enableOfflineQueue: false`, `maxRetriesPerRequest: 1`, and throttled error logging.
- `backend/src/cache/job-status-cache.ts` — `JobStatusCache` (`get`, `set` with `EX` TTL, `invalidate`, `recordWorkerHeartbeat`).
- `backend/src/modules/health/health.controller.ts` — `getReadiness()` checks `database`, `redis`, and `kafka`.
- `backend/src/modules/jobs/job.service.ts` — `getJobStatusSnapshot()`, cache `set` on create, `invalidate` on cancel.
- `backend/src/scheduler/scheduler.service.ts` & `backend/src/worker/worker.service.ts` & `backend/src/modules/dlq/dlq.service.ts` — post-commit `jobStatusCache.invalidate(...)`.

### Worker Heartbeat & Lease Renewal
- `backend/src/worker/lease-heartbeat.ts` — `LeaseHeartbeatManager` (`start`, `tick`, `stop`, `hasLostLease`, `getRenewalCount`, `inFlight` anti-overlap guard).
- `backend/src/worker/worker.service.ts` — `renewLease()` runs parameterized SQL `UPDATE "jobs" ... WHERE id = ... AND status = 'RUNNING'::"job_status" AND lease_owner = ... AND fencing_token = ...`; `heartbeat.stop()` runs in `finally`; `stopAllHeartbeats()` called in `backend/src/worker.server.ts`.
- `backend/src/config/runtime-env.ts` — validates `WORKER_HEARTBEAT_INTERVAL_MS < WORKER_LEASE_MS`.

### DLQ Prisma Model & Migrations
- `backend/prisma/schema.prisma` (lines 199–223) — `model DlqEntry` mapped to `dlq_entries`, linked to `Job` (`ON DELETE CASCADE`) and `User` (`ON DELETE SET NULL`), unique `(jobId, replayIdempotencyKey)`.
- Migrations on disk (3 total):
  1. `backend/prisma/migrations/20261229000000_init/migration.sql`
  2. `backend/prisma/migrations/20261230000000_add_outbox_events/migration.sql`
  3. `backend/prisma/migrations/20261231000000_add_dlq_entries/migration.sql`

### Kafka Topic Provisioning & Outbox Events
- `backend/src/config/kafka-env.ts` — `KAFKA_JOB_READY_TOPIC` (`job.dispatch`), `KAFKA_JOB_STATUS_TOPIC` (`job.status`), `KAFKA_JOB_DLQ_TOPIC` (`job.dlq`).
- `backend/src/messaging/kafka.admin.ts` — `getDefaultTopicSpecs()` returns all 3 topics; `ensureTopicsExist()` creates missing topics.
- `backend/src/outbox/outbox-events.ts` — `enqueueJobStatusOutboxEvent()`, `enqueueDlqOutboxEvent()`.
- `backend/src/outbox-publisher.server.ts` & `backend/src/worker.server.ts` & `backend/src/realtime/status-event-bridge.ts` — call `ensureTopicsExist(kafka)` on startup.

### Socket.IO & Frontend Real-Time Integration
- `backend/src/realtime/socket.server.ts` — `extractSocketToken()`, `verifySocketToken()`, `attachSocketServer()`, `emitJobUpdatedEvent()`, `closeSocketServer()`.
- `backend/src/realtime/status-event-bridge.ts` — Kafka `job.status` consumer emitting `job:updated` to rooms.
- `backend/src/server.ts` — calls `attachSocketServer(server)` and `startBridgeWithRetry()`.
- `frontend/package.json` — `"socket.io-client": "^4.8.1"`.
- `frontend/src/realtime/socket.ts`, `frontend/src/context/RealtimeContext.tsx`, `frontend/src/components/Layout.tsx`, `frontend/src/pages/DashboardPage.tsx`, `frontend/src/pages/JobDetailPage.tsx`, `frontend/src/pages/DlqPage.tsx`.

### Prometheus Metrics
- `backend/src/observability/metrics.ts` — `MetricsRegistry` + `startMetricsServer()`.
- `backend/src/app.ts` — `GET /metrics` calling `refreshApiGauges()` (`jobs_by_status`, `outbox_pending_count`, `dlq_active_count`, `redis_up`, `http_requests_total`).
- `backend/src/scheduler.server.ts` (`9101`), `backend/src/outbox-publisher.server.ts` (`9102`), `backend/src/worker.server.ts` (`9103`).

---

## 3. Missing Implementations & Architectural Gaps

These are **not** missing core Day 5 features, but real gaps/limitations found during the audit:

1. **Multi-replica Socket.IO scaling gap:** No `@socket.io/redis-adapter` is installed. If `backend` scales to 2+ replicas sharing `KAFKA_STATUS_CONSUMER_GROUP = 'job-status-realtime'`, sockets connected to another replica will miss `job:updated` events.
2. **No Redis rate-limiting middleware:** Only caching and short-TTL worker presence keys are implemented.
3. **No cooperative `AbortSignal` cancellation inside running handlers on lost lease:** When `LeaseHeartbeatManager` detects a lost lease, it stops renewing but cannot abort an already-executing handler promise (final DB write is still safely blocked by `fencing_token`).
4. **Background metrics ports (`9101`–`9103`) are internal-only:** Not published to host ports in `docker-compose.yml` (intentional to avoid `--scale` port collisions, ready for Day 7 in-cluster Prometheus scraping).
5. **No `job.dlq` consumer service yet:** Events are durably written to `dlq_entries` and published to Kafka `job.dlq`, and inspected/replayed via REST + UI reading PostgreSQL `dlq_entries`.
6. **Lockfile drift check not run:** `backend/package-lock.json` exists on disk, and `backend/Dockerfile` runs `npm install` (not `npm ci`). Confirm lockfiles match `package.json` cleanly when running `npm install`.

---

## 4. Docker Image & Build Discrepancies

1. **Bug in `frontend/Dockerfile` (confirmed on disk):**
   - `docker-compose.yml` passes `VITE_SOCKET_URL` as a build arg to `frontend`, **but `frontend/Dockerfile` (lines 12–15) only declares `ARG VITE_API_BASE_URL` / `ENV VITE_API_BASE_URL`.**
   - Docker silently ignores undeclared build args. In local default setup (`localhost:4000`), `frontend/src/realtime/socket.ts` falls back to deriving the Socket.IO URL from `VITE_API_BASE_URL`, so it still works locally — but any custom `VITE_SOCKET_URL` override will be ignored.
2. **Outdated Docker image hypothesis (strongly supported):**
   - `backend/Dockerfile` copies `package.json`, `prisma/`, and `src/` at build time (`COPY ...`), generates Prisma Client, compiles `dist/`, and runs `npx prisma migrate deploy && node dist/server.js`.
   - `docker-compose.yml` has **no** bind mounts for `./backend/src`, `./backend/dist`, or `./backend/prisma`.
   - Therefore, running `docker compose up -d` without `--build` (or rebuilding only one service) leaves containers on stale **Day 4** images.
3. **Minor `docker-compose.yml` readiness discrepancy:**
   - `backend` depends on `redis: condition: service_started` rather than `service_healthy` even though `redis` defines a `ping` healthcheck. (Non-fatal because Redis client degrades gracefully and reconnects, but `service_healthy` avoids startup `degraded` warnings.)
4. **Unused `build` duplication (minor):**
   - `backend`, `scheduler`, `outbox-publisher`, and `worker` all specify `build: context: ./backend` separately. Rebuilding only one service leaves the others on an older image — always rebuild all four together.

---

## 5. Database Migration Discrepancies

- **On disk (`backend/prisma/migrations/`):** **3** migrations exist:
  1. `20261229000000_init`
  2. `20261230000000_add_outbox_events`
  3. `20261231000000_add_dlq_entries`
- **In `backend/prisma/schema.prisma`:** `DlqEntry` (`dlq_entries`) matches `20261231000000_add_dlq_entries/migration.sql` accurately (columns, types, PK, FKs, unique index, and both secondary indexes match).
- **Root cause of "running backend reports only two Prisma migrations":**
  - The running `job-scheduler-backend` container was built **before** `20261231000000_add_dlq_entries` was added to `backend/prisma/migrations/`.
  - Even though `20261231000000_add_dlq_entries` is on your Windows host disk, `npx prisma migrate deploy` inside the container only sees the `prisma/migrations/` directory baked into that Docker image!

---

## 6. Recommended Fixes in Priority Order

1. **[P0 — Immediate, no code edit needed] Rebuild ALL Day 5 containers & confirm 3 migrations apply (preserving volumes):**
   ```powershell
   docker compose up -d --build
   docker compose logs --tail=40 backend
   docker compose ps
   ```
   Confirm backend logs show `3 migrations found in prisma/migrations` and `20261231000000_add_dlq_entries` applied, and `job-scheduler-redis` is `healthy`.
2. **[P0 — Verify runtime health, topics & DB table]:**
   ```powershell
   curl http://localhost:4000/readyz
   curl http://localhost:4000/metrics
   docker exec job-scheduler-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
   docker exec job-scheduler-postgres psql -U postgres -d job_scheduler -c "\dt" -c "SELECT migration_name, finished_at FROM _prisma_migrations ORDER BY started_at;"
   ```
3. **[P1 — Small Dockerfile fix] Add `ARG VITE_SOCKET_URL` & `ENV VITE_SOCKET_URL=${VITE_SOCKET_URL}` to `frontend/Dockerfile`:**
   Ensures custom Socket.IO URLs passed from `docker-compose.yml` are actually baked into the Vite bundle.
4. **[P1 — Run test suite locally to establish real verification evidence]:**
   ```powershell
   cd backend
   npm run typecheck
   npm test
   # With Postgres, Redis, and Kafka running:
   $env:RUN_INTEGRATION_TESTS="true"
   $env:DATABASE_URL="postgresql://postgres:<your-password>@localhost:5432/job_scheduler?schema=public"
   $env:KAFKA_BROKERS="localhost:9092"
   $env:REDIS_URL="redis://localhost:6379"
   npx vitest run tests/integration
   ```
5. **[P2 — Compose polish] Switch `backend.depends_on.redis.condition` from `service_started` to `service_healthy`** (if you want Redis ready before the first API readiness probe).
6. **[P2 — Multi-replica scaling (Day 6+)]** Add `@socket.io/redis-adapter` before scaling `backend` beyond 1 replica, and switch Dockerfiles to `npm ci` once lockfiles are verified and committed.
