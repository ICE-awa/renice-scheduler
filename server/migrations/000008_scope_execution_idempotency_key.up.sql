BEGIN;

ALTER TABLE executions
    DROP CONSTRAINT executions_idempotency_key_key;

ALTER TABLE executions
    ADD CONSTRAINT uq_executions_trigger_idempotency
    UNIQUE (trigger_type, idempotency_key);

COMMIT;
