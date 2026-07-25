BEGIN;

CREATE INDEX idx_executions_pending_due
    ON executions (scheduled_at, id)
    WHERE status = 'pending';

COMMIT;