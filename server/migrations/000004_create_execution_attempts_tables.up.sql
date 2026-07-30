BEGIN;

CREATE TABLE execution_attempts (
    id UUID PRIMARY KEY,
    execution_id UUID NOT NULL,
    attempt_no SMALLINT NOT NULL
        CHECK (attempt_no > 0),

    worker_id TEXT,
    status TEXT NOT NULL DEFAULT 'scheduled'
        CHECK (status IN (
            'scheduled', 'running', 'success', 'failed',
            'timeout', 'cancelled', 'rejected'
        )),

    fencing_token BIGINT GENERATED ALWAYS AS IDENTITY,

    deadline_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    output BYTEA,
    error_message TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_execution_attempts_no
        UNIQUE (execution_id, attempt_no),
    CONSTRAINT uq_execution_attempts_fencing
        UNIQUE (fencing_token),

    CONSTRAINT ck_execution_attempts_running CHECK (
        status <> 'running'
        OR (
            worker_id IS NOT NULL
            AND started_at IS NOT NULL
            AND deadline_at IS NOT NULL
        )
    ),

    CONSTRAINT ck_execution_attempts_finished_at CHECK (
        (
            status IN ('success', 'failed', 'timeout', 'cancelled', 'rejected')
            AND finished_at IS NOT NULL
        )
        OR
        (
            status IN ('scheduled', 'running')
            AND finished_at IS NULL
        )
    )
);

CREATE UNIQUE INDEX uq_execution_attempts_one_active
    ON execution_attempts(execution_id)
    WHERE status IN ('scheduled', 'running');

CREATE INDEX idx_execution_attempts_deadline
    ON execution_attempts(deadline_at, id)
    WHERE status = 'running';

COMMIT;