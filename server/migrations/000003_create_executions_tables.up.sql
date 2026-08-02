BEGIN;

CREATE TABLE executions (
    id UUID PRIMARY KEY,
    task_id UUID NOT NULL,
    schedule_id UUID,

    idempotency_key TEXT NOT NULL UNIQUE
        CHECK (btrim(idempotency_key) <> ''),

    trigger_type TEXT NOT NULL
        CHECK (trigger_type IN ('scheduled', 'manual')),
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN (
            'pending', 'scheduled', 'running', 'success',
            'failed', 'timeout', 'cancelled'
        )),

    scheduled_at TIMESTAMPTZ NOT NULL,

    task_type TEXT NOT NULL,
    task_payload JSONB NOT NULL
        CHECK (jsonb_typeof(task_payload) = 'object'),
    timeout_seconds INTEGER NOT NULL
        CHECK (timeout_seconds > 0),
    max_attempts SMALLINT NOT NULL
        CHECK (max_attempts > 0),
    retry_backoff_seconds INTEGER NOT NULL
        CHECK (retry_backoff_seconds >= 0),

    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT ck_executions_trigger_source CHECK (
        (trigger_type = 'scheduled' AND schedule_id IS NOT NULL)
        OR
        (trigger_type = 'manual' AND schedule_id IS NULL)
    ),

    CONSTRAINT ck_executions_finished_at CHECK (
        (
            status IN ('success', 'failed', 'timeout', 'cancelled')
            AND finished_at IS NOT NULL
        )
        OR
        (
            status IN ('pending', 'scheduled', 'running')
            AND finished_at IS NULL
        )
    )
);

CREATE UNIQUE INDEX uq_executions_schedule_fire
    ON executions(schedule_id, scheduled_at)
    WHERE schedule_id IS NOT NULL;

CREATE INDEX idx_executions_runnable
    ON executions(status, scheduled_at, id)
    WHERE status IN ('scheduled');

CREATE INDEX idx_executions_task_history
    ON executions(task_id, created_at DESC);

COMMIT;