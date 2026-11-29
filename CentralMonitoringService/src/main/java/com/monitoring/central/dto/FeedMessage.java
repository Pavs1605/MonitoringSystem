package com.monitoring.central.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * D7: message pushed to the WebSocket feed. READING carries the reading fields; ALARM carries the same
 * plus threshold and thresholdUnit. value and unit are the original ones from the warehouse (D27).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record FeedMessage(MessageType messageType, UUID readingId, String warehouseId, String sensorId,
                          String sensorType, String value, String unit, Instant receivedAt,
                          BigDecimal threshold, String thresholdUnit) {

    public static FeedMessage reading(ReadingMessage r) {
        return new FeedMessage(MessageType.READING, r.readingId(), r.warehouseId(), r.sensorId(),
                r.sensorType(), r.value(), r.unit(), r.receivedAt(), null, null);
    }

    public static FeedMessage alarm(ReadingMessage r, BigDecimal threshold, String thresholdUnit) {
        return new FeedMessage(MessageType.ALARM, r.readingId(), r.warehouseId(), r.sensorId(),
                r.sensorType(), r.value(), r.unit(), r.receivedAt(), threshold, thresholdUnit);
    }
}
