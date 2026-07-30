BEGIN;

CREATE TABLE task_schedules (
    id UUID PRIMARY KEY,
    task_id UUID NOT NULL,

    schedule_type TEXT NOT NULL
        CHECK (schedule_type IN ('once', 'cron')),
    cron_expression TEXT,
    run_at TIMESTAMPTZ,
    timezone TEXT NOT NULL DEFAULT 'Asia/Shanghai'
        CHECK (btrim(timezone) <> ''),

    next_run_at TIMESTAMPTZ,
    last_triggered_at TIMESTAMPTZ,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT ck_task_schedules_config CHECK (
        (
            schedule_type = 'once'
            AND run_at IS NOT NULL
            AND cron_expression IS NULL
        )
        OR
        (
            schedule_type = 'cron'
            AND run_at IS NULL
            AND NULLIF(btrim(cron_expression), '') IS NOT NULL
        )
    ),

    CONSTRAINT ck_task_schedules_enabled_next_run
        CHECK (NOT enabled OR next_run_at IS NOT NULL)
);

CREATE INDEX idx_task_schedules_task_id ON task_schedules(task_id);

CREATE INDEX idx_task_schedules_due ON task_schedules(next_run_at, id) WHERE enabled = TRUE AND next_run_at IS NOT NULL;

COMMIT;