-- 0001_init.sql — core schema for the distributed job queue.
--
-- Design notes:
--   * Postgres is the source of truth for job state. Redis holds only job IDs
--     as a fast, ordered index and can be rebuilt from these tables.
--   * `jobs.state` carries the lifecycle state (see internal/domain/job.go). A
--     CHECK constraint pins the allowed values so a code bug cannot persist a
--     state the application does not understand.
--   * `executions` is append-only attempt history, kept separate from the
--     mutable `jobs` row so it can grow and be queried without bloating job
--     lookups.

CREATE TABLE IF NOT EXISTS jobs (
    id          UUID PRIMARY KEY,
    type        TEXT        NOT NULL,
    queue       TEXT        NOT NULL DEFAULT 'default',
    payload     JSONB       NOT NULL DEFAULT '{}'::jsonb,
    priority    SMALLINT    NOT NULL DEFAULT 0,
    state       TEXT        NOT NULL,
    attempts    INTEGER     NOT NULL DEFAULT 0,
    max_retries INTEGER     NOT NULL DEFAULT 0,
    run_at      TIMESTAMPTZ NOT NULL,
    timeout_ms  BIGINT      NOT NULL DEFAULT 0,
    last_error  TEXT        NOT NULL DEFAULT '',
    result      JSONB,
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    CONSTRAINT jobs_state_chk CHECK (state IN (
        'pending','queued','running','completed',
        'failed','retrying','dead_letter','cancelled'
    )),
    CONSTRAINT jobs_priority_chk CHECK (priority BETWEEN 0 AND 9)
);

-- Dashboard and worker queries filter heavily by (queue, state); the run_at
-- index serves the delayed-job promoter and any time-ordered listing.
CREATE INDEX IF NOT EXISTS idx_jobs_queue_state ON jobs (queue, state);
CREATE INDEX IF NOT EXISTS idx_jobs_state       ON jobs (state);
CREATE INDEX IF NOT EXISTS idx_jobs_run_at      ON jobs (run_at);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at  ON jobs (created_at DESC);

CREATE TABLE IF NOT EXISTS workers (
    id             TEXT PRIMARY KEY,
    hostname       TEXT        NOT NULL DEFAULT '',
    queues         TEXT[]      NOT NULL DEFAULT '{}',
    concurrency    INTEGER     NOT NULL DEFAULT 1,
    status         TEXT        NOT NULL,
    last_heartbeat TIMESTAMPTZ NOT NULL,
    registered_at  TIMESTAMPTZ NOT NULL
);

-- The registry reaper scans for workers whose heartbeat has aged out.
CREATE INDEX IF NOT EXISTS idx_workers_last_heartbeat ON workers (last_heartbeat);

CREATE TABLE IF NOT EXISTS executions (
    id          UUID PRIMARY KEY,
    job_id      UUID        NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id   TEXT        NOT NULL,
    attempt     INTEGER     NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    success     BOOLEAN     NOT NULL,
    error       TEXT        NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_executions_job_id ON executions (job_id);
