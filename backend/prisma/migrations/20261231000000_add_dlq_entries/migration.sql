-- CreateTable
CREATE TABLE "dlq_entries" (
    "id" UUID NOT NULL,
    "job_id" UUID NOT NULL,
    "attempt_number" INTEGER NOT NULL,
    "worker_id" VARCHAR(128),
    "error_code" VARCHAR(64) NOT NULL,
    "error_message" TEXT NOT NULL,
    "correlation_id" VARCHAR(64) NOT NULL,
    "snapshot" JSONB NOT NULL,
    "quarantined_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "replayed_at" TIMESTAMPTZ(3),
    "replayed_by_user_id" UUID,
    "replay_idempotency_key" VARCHAR(128),
    "replay_count" INTEGER NOT NULL DEFAULT 0,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "dlq_entries_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "uq_dlq_entries_job_replay_key" ON "dlq_entries"("job_id", "replay_idempotency_key");

-- CreateIndex
CREATE INDEX "idx_dlq_entries_job_id_quarantined" ON "dlq_entries"("job_id", "quarantined_at");

-- CreateIndex
CREATE INDEX "idx_dlq_entries_replayed_at_quarantined" ON "dlq_entries"("replayed_at", "quarantined_at");

-- AddForeignKey
ALTER TABLE "dlq_entries" ADD CONSTRAINT "dlq_entries_job_id_fkey" FOREIGN KEY ("job_id") REFERENCES "jobs"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "dlq_entries" ADD CONSTRAINT "dlq_entries_replayed_by_user_id_fkey" FOREIGN KEY ("replayed_by_user_id") REFERENCES "users"("id") ON DELETE SET NULL ON UPDATE CASCADE;
