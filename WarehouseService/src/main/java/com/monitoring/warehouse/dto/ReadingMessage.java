package com.monitoring.warehouse.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka message value (JSON). Key is "<warehouseId>:<sensorId>" (Central D39).
 * warehouseId comes from warehouse.id (Central D36); value is a string, as stored (D33);
 * unit is sensor.unit (D32); receivedAt is included as decided.
 */
public record ReadingMessage(UUID readingId, String warehouseId, String sensorId, String sensorType,
                             String value, String unit, Instant receivedAt) {
}
