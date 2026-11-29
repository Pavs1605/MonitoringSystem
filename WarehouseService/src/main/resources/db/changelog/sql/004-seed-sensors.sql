--liquibase formatted sql

--changeset warehouse:004-seed-sensors
-- D29: sensors seeded by Liquibase (the four simulated sensors from the sender projects)
INSERT INTO warehouse.sensor (sensor_id, sensor_type, unit) VALUES ('t1', 'TEMPERATURE', 'CELSIUS');
INSERT INTO warehouse.sensor (sensor_id, sensor_type, unit) VALUES ('t2', 'TEMPERATURE', 'CELSIUS');
INSERT INTO warehouse.sensor (sensor_id, sensor_type, unit) VALUES ('h1', 'HUMIDITY', 'PERCENT');
INSERT INTO warehouse.sensor (sensor_id, sensor_type, unit) VALUES ('h2', 'HUMIDITY', 'PERCENT');
--rollback DELETE FROM warehouse.sensor WHERE sensor_id IN ('t1', 't2', 'h1', 'h2');
