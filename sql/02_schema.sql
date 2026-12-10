-- Application schema. Runs automatically on first container start.

\connect ingestion

-- One row per JSONPlaceholder post. post_id is the API's own id and is the
-- primary key, which is what makes the upsert idempotent.
CREATE TABLE IF NOT EXISTS posts (
    post_id     INTEGER     PRIMARY KEY,
    user_id     INTEGER     NOT NULL,
    title       TEXT        NOT NULL,
    body        TEXT        NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_posts_user_id ON posts (user_id);

-- Audit trail: one row per pipeline execution, so "did it run and did it
-- work?" is answerable with SQL alone.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id        BIGSERIAL   PRIMARY KEY,
    dag_run_id    TEXT,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT        NOT NULL
                  CHECK (status IN ('running', 'success', 'failed')),
    rows_fetched  INTEGER     NOT NULL DEFAULT 0,
    rows_written  INTEGER     NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at
    ON pipeline_runs (started_at DESC);
