BEGIN;

ALTER TABLE executions
    DROP CONSTRAINT uq_executions_trigger_idempotency;

ALTER TABLE executions
    ADD CONSTRAINT executions_idempotency_key_key
    UNIQUE (idempotency_key);

COMMIT;
