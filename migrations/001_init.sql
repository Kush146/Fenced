-- Fenced :: 001_init. Structure is fixed; `IF NOT EXISTS` only makes the file safe to re-run.
-- Two schema facts handled in application code rather than by changing the DDL:
-- 1. jobs.idempotency_key is VARCHAR(255) but idempotency_ledger.idempotency_key is UUID, so the
--    worker derives a deterministic RFC 4122 v5 UUID from the job key (see ledger.ts).
-- 2. There is no `last_error` column, so failure reasons go to the structured log, not the row.

BEGIN;

-- gen_random_uuid() is built in on PG >= 13; pgcrypto covers older servers.
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    task_type VARCHAR(50) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    epoch INT NOT NULL DEFAULT 0,
    claimed_by VARCHAR(255),
    claimed_at TIMESTAMP WITH TIME ZONE,
    last_heartbeat_at TIMESTAMP WITH TIME ZONE,
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    available_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_jobs_poll ON jobs (status, available_at) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS idempotency_ledger (
    idempotency_key UUID PRIMARY KEY,
    job_id UUID REFERENCES jobs(id),
    status VARCHAR(20) NOT NULL,
    external_provider_id VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

COMMIT;

-- Scaling note, intentionally NOT applied because the schema is fixed: the reaper's predicate
-- (status = 'processing' AND last_heartbeat_at < ...) has no supporting index, so it scans the
-- processing set. At volume you would add:
--   CREATE INDEX idx_jobs_reaper ON jobs (last_heartbeat_at) WHERE status = 'processing';
-- That set is bounded by (workers x concurrency), so the scan is cheap at this system's scale.
