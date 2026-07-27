BEGIN;

ALTER TABLE executions
    ADD COLUMN next_dispatch_at TIMESTAMPTZ;

UPDATE executions
SET next_dispatch_at = scheduled_at
WHERE next_dispatch_at IS NULL;

ALTER TABLE executions
    ALTER COLUMN next_dispatch_at SET NOT NULL;

DROP INDEX IF EXISTS idx_executions_pending_due;

CREATE INDEX idx_executions_pending_due
    ON executions(next_dispatch_at, id)
    WHERE status = 'pending';

ALTER TABLE execution_attempts
    ADD COLUMN ack_deadline_at TIMESTAMPTZ;

UPDATE execution_attempts
SET ack_deadline_at = created_at
WHERE status = 'scheduled'
    AND ack_deadline_at IS NULL;

ALTER TABLE execution_attempts
    ADD CONSTRAINT ck_execution_attempts_ack_deadline
    CHECK (
        status <> 'scheduled'
        OR ack_deadline_at IS NOT NULL
    );

CREATE INDEX idx_execution_attempts_ack_deadline
    ON execution_attempts(ack_deadline_at, id)
    WHERE status = 'scheduled';

COMMIT;