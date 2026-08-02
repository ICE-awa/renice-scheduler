BEGIN;

CREATE TABLE tasks (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL CHECK (btrim(name) <> ''),
    description TEXT NOT NULL DEFAULT '',
    task_type TEXT NOT NULL CHECK (task_type IN ('http')),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),

    timeout_seconds INTEGER NOT NULL DEFAULT 30
        CHECK (timeout_seconds BETWEEN 1 AND 86400),
    max_attempts SMALLINT NOT NULL DEFAULT 3
        CHECK (max_attempts BETWEEN 1 AND 20),
    retry_backoff_seconds INTEGER NOT NULL DEFAULT 5
        CHECK (retry_backoff_seconds BETWEEN 0 AND 86400),

    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    archived_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_tasks_archived_disabled
        CHECK (archived_at IS NULL OR enabled = FALSE)
);

COMMIT;