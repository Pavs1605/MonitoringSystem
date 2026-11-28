package com.monitoring.warehouse.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** D29: sensor reference table (seeded by Liquibase), source of truth and allow-list. */
@Entity
@Table(name = "sensor")
public class Sensor {

    @Id
    @Column(name = "sensor_id")
    private String sensorId;

    @Column(name = "sensor_type", nullable = false)
    private String sensorType;

    /** D32: the unit the sensor sends, e.g. CELSIUS, PERCENT, FAHRENHEIT. */
    @Column(name = "unit", nullable = false)
    private String unit;

    protected Sensor() {
        // for JPA
    }

    public Sensor(String sensorId, String sensorType, String unit) {
        this.sensorId = sensorId;
        this.sensorType = sensorType;
        this.unit = unit;
    }

    public String getSensorId() {
        return sensorId;
    }

    public String getSensorType() {
        return sensorType;
    }

    public String getUnit() {
        return unit;
    }
}
