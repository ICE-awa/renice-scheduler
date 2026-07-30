BEGIN;

CREATE TABLE execution_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id UUID NOT NULL,
    attempt_id UUID,

    entity_type TEXT NOT NULL
        CHECK (entity_type IN ('execution', 'attempt')),
    event_type TEXT NOT NULL
        CHECK (btrim(event_type) <> ''),
    from_status TEXT,
    to_status TEXT,

    actor_type TEXT NOT NULL DEFAULT 'system'
        CHECK (actor_type IN ('system', 'scheduler', 'worker', 'api')),
    actor_id TEXT,
    message TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),

    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT ck_execution_events_entity CHECK (
        (entity_type = 'execution' AND attempt_id IS NULL)
        OR
        (entity_type = 'attempt' AND attempt_id IS NOT NULL)
    )
);

CREATE INDEX idx_execution_events_timeline
    ON execution_events(execution_id, created_at, id);

CREATE INDEX idx_execution_events_attempt
    ON execution_events(attempt_id)
    WHERE attempt_id IS NOT NULL;

COMMIT;