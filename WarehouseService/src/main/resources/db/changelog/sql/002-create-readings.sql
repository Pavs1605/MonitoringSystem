--liquibase formatted sql

--changeset warehouse:002-create-readings
-- D27: one generic readings table. D15: no range constraints, no unique constraint on sensor_id.
-- D17: id is a UUID v7 (native uuid column). D33: value is VARCHAR. D13: server received time.
-- D35: sensor_id references sensor.
CREATE TABLE warehouse.readings (
    id          UUID                     NOT NULL PRIMARY KEY,
    sensor_id   VARCHAR(64)              NOT NULL,
    value       VARCHAR(255)             NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT fk_readings_sensor FOREIGN KEY (sensor_id) REFERENCES warehouse.sensor (sensor_id)
);
--rollback DROP TABLE warehouse.readings;
