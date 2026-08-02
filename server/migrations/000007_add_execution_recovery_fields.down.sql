BEGIN;

DROP INDEX IF EXISTS idx_execution_attempts_ack_deadline;

ALTER TABLE execution_attempts
    DROP CONSTRAINT IF EXISTS ck_execution_attempts_ack_deadline;

ALTER TABLE execution_attempts
    DROP COLUMN IF EXISTS ack_deadline_at;

DROP INDEX IF EXISTS idx_executions_pending_due;

ALTER TABLE executions
    DROP COLUMN IF EXISTS next_dispatch_at;

CREATE INDEX idx_executions_pending_due
    ON executions(scheduled_at, id)
    WHERE status = 'pending';

COMMIT;