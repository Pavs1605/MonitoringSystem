package com.monitoring.warehouse.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * One claimed outbox row joined with its reading and sensor (D28: read through the reference id).
 * Also the JSON body sent to Kafka, minus {@code outboxId} (see {@link ReadingMessage}).
 */
public record OutboxMessage(UUID outboxId, UUID readingId, String sensorId, String sensorType,
                            String value, String unit, Instant receivedAt) {

    public ReadingMessage toReadingMessage(String warehouseId) {
        return new ReadingMessage(readingId, warehouseId, sensorId, sensorType, value, unit, receivedAt);
    }
}
