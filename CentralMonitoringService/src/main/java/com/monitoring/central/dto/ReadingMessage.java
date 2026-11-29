package com.monitoring.central.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka message value from the warehouse (JSON, mapped straight to this DTO, D18).
 * Key is "<warehouseId>:<sensorId>" (D39). value is a string, as the warehouse stores it.
 */
public record ReadingMessage(UUID readingId, String warehouseId, String sensorId, String sensorType,
                             String value, String unit, Instant receivedAt) {
}
