--liquibase formatted sql

--changeset warehouse:003-create-outbox
-- D28: one generic outbox table, referencing the reading (no payload copy). D20: status.
CREATE TABLE warehouse.outbox (
    id              UUID                     NOT NULL PRIMARY KEY,
    reading_id      UUID                     NOT NULL,
    retry_count     INT                      NOT NULL DEFAULT 0,
    status          VARCHAR(16)              NOT NULL,
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    last_updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT fk_outbox_reading FOREIGN KEY (reading_id) REFERENCES warehouse.readings (id)
);
-- The poller looks rows up by status (pending, and in_progress for the stuck-row reset)
CREATE INDEX idx_outbox_status_created ON warehouse.outbox (status, created_at);
--rollback DROP TABLE warehouse.outbox;
