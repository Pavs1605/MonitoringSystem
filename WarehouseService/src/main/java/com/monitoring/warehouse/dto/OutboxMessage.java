package com.monitoring.warehouse.dto;

import java.time.Instant;
import java.util.UUID;

/**
 * One claimed outbox row joined with its reading (D28: read through the reference id; D42: type and unit from the reading).
 * Also the JSON body sent to Kafka, minus {@code outboxId}, {@code retryCount} and {@code createdAt}
 * (see {@link ReadingMessage}); those two drive the retry backoff and the give-up check (review F2).
 */
public record OutboxMessage(UUID outboxId, UUID readingId, String sensorId, String sensorType,
                            String value, String unit, Instant receivedAt,
                            int retryCount, Instant createdAt) {

    public ReadingMessage toReadingMessage(String warehouseId) {
        return new ReadingMessage(readingId, warehouseId, sensorId, sensorType, value, unit, receivedAt);
    }
}
