package com.monitoring.central.config;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import com.monitoring.central.service.Unit;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** All Central settings, bound from application.properties (prefix "central"). Configurable by default. */
@ConfigurationProperties(prefix = "central")
public record CentralProperties(Kafka kafka, Websocket websocket, Thresholds thresholds) {

    /** D13: exact topic names. D31: retry count and fixed backoff for temporary failures. */
    public record Kafka(List<String> topics, Retry retry) {
    }

    public record Retry(int maxRetries, Duration backoff) {
    }

    /** D34: WebSocket endpoint path. */
    public record Websocket(String path) {
    }

    /**
     * D25/D38: required defaults per sensor type (at least one), plus optional overrides per warehouse + sensor.
     * An override wins over the default of the reading's sensor type.
     */
    public record Thresholds(List<DefaultThreshold> defaults, List<Threshold> overrides) {
    }

    /** D25: required default threshold for one sensor type (e.g. TEMPERATURE); D27: unit of the value. */
    public record DefaultThreshold(String sensorType, BigDecimal value, Unit unit) {
    }

    /** D25: optional override for one warehouse + sensor; D27: unit of the threshold value. */
    public record Threshold(String warehouseId, String sensorId, BigDecimal value, Unit unit) {
    }
}
