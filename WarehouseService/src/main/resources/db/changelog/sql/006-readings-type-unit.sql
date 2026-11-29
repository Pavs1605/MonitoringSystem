--liquibase formatted sql

--changeset warehouse:006-readings-type-unit
-- D42: sensor type and unit are stored on each reading when it is received (from the listener config),
-- so a later config change never relabels readings that are already stored or still waiting to be sent.
-- The sensor reference table, its allow-list role and the readings -> sensor foreign key are removed.
ALTER TABLE warehouse.readings ADD COLUMN sensor_type VARCHAR(32);
ALTER TABLE warehouse.readings ADD COLUMN unit VARCHAR(32);
-- Existing rows keep the type and unit they had through the sensor table
UPDATE warehouse.readings r
   SET sensor_type = (SELECT s.sensor_type FROM warehouse.sensor s WHERE s.sensor_id = r.sensor_id),
       unit        = (SELECT s.unit        FROM warehouse.sensor s WHERE s.sensor_id = r.sensor_id);
ALTER TABLE warehouse.readings ALTER COLUMN sensor_type SET NOT NULL;
ALTER TABLE warehouse.readings ALTER COLUMN unit SET NOT NULL;
ALTER TABLE warehouse.readings DROP CONSTRAINT fk_readings_sensor;
DROP TABLE warehouse.sensor;
--rollback CREATE TABLE warehouse.sensor (sensor_id VARCHAR(64) NOT NULL PRIMARY KEY, sensor_type VARCHAR(32) NOT NULL, unit VARCHAR(32) NOT NULL);
--rollback INSERT INTO warehouse.sensor (sensor_id, sensor_type, unit) SELECT DISTINCT sensor_id, sensor_type, unit FROM warehouse.readings;
--rollback ALTER TABLE warehouse.readings ADD CONSTRAINT fk_readings_sensor FOREIGN KEY (sensor_id) REFERENCES warehouse.sensor (sensor_id);
--rollback ALTER TABLE warehouse.readings DROP COLUMN unit;
--rollback ALTER TABLE warehouse.readings DROP COLUMN sensor_type;
