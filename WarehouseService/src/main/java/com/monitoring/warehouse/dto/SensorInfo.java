package com.monitoring.warehouse.dto;

/** Immutable cached copy of one sensor row (D30). */
public record SensorInfo(String sensorId, String sensorType, String unit) {
}
