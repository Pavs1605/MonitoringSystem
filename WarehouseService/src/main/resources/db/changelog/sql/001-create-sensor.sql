--liquibase formatted sql

--changeset warehouse:001-create-sensor
-- D29: sensor reference table, source of truth and allow-list
CREATE TABLE warehouse.sensor (
    sensor_id   VARCHAR(64) NOT NULL PRIMARY KEY,
    sensor_type VARCHAR(32) NOT NULL,
    unit        VARCHAR(32) NOT NULL
);
--rollback DROP TABLE warehouse.sensor;
