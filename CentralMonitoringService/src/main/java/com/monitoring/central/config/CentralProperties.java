package com.monitoring.central.config;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import com.monitoring.central.service.Unit;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** All Central settings, bound from application.properties (prefix "central"). Configurable by default. */
@ConfigurationProperties(prefix = "central")
public record CentralProperties(Kafka kafka, Alarm alarm, Websocket websocket, List<Threshold> thresholds) {

    /** D13: exact topic names. D31: retry count and fixed backoff for temporary failures. */
    public record Kafka(List<String> topics, Retry retry) {
    }

    public record Retry(int maxRetries, Duration backoff) {
    }

    /** D30: readings older than maxAge (by receivedAt) never raise an alarm. */
    public record Alarm(Duration maxAge) {
    }

    /** D34: WebSocket endpoint path. */
    public record Websocket(String path) {
    }

    /** D25: one threshold per warehouse + sensor; D27: unit of the threshold value. */
    public record Threshold(String warehouseId, String sensorId, BigDecimal value, Unit unit) {
    }
}
