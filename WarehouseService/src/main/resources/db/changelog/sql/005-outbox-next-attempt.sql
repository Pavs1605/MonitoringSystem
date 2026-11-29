--liquibase formatted sql

--changeset warehouse:005-outbox-next-attempt
-- Review F2: a row that failed on a broker/network error stays 'pending' and is retried with a growing
-- backoff. next_attempt_at is the earliest time the poller may claim it again.
ALTER TABLE warehouse.outbox ADD COLUMN next_attempt_at TIMESTAMP WITH TIME ZONE;
UPDATE warehouse.outbox SET next_attempt_at = created_at WHERE next_attempt_at IS NULL;
ALTER TABLE warehouse.outbox ALTER COLUMN next_attempt_at SET NOT NULL;
-- The poller now looks up pending rows that are due
DROP INDEX warehouse.idx_outbox_status_created;
CREATE INDEX idx_outbox_status_next_attempt ON warehouse.outbox (status, next_attempt_at);
--rollback DROP INDEX warehouse.idx_outbox_status_next_attempt;
--rollback CREATE INDEX idx_outbox_status_created ON warehouse.outbox (status, created_at);
--rollback ALTER TABLE warehouse.outbox DROP COLUMN next_attempt_at;
