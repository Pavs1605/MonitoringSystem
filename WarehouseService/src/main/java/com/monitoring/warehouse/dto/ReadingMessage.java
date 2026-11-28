package com.monitoring.warehouse.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka message value (JSON). Key is sensorId (D21).
 * value is a string, as stored (D33); unit is sensor.unit (D32); receivedAt is included as decided.
 */
public record ReadingMessage(UUID readingId, String sensorId, String sensorType,
                             String value, String unit, Instant receivedAt) {
}
