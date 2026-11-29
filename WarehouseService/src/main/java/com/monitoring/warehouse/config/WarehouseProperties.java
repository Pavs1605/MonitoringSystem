package com.monitoring.warehouse.config;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * All warehouse settings, bound from application.properties (prefix "warehouse").
 * Settings are configurable by default (D5, D19, D23, Kafka-step decisions).
 * {@code id} (warehouse.id) identifies this warehouse in every Kafka message (Central D36).
 */
@ConfigurationProperties(prefix = "warehouse")
public record WarehouseProperties(String id, Udp udp, Outbox outbox, Kafka kafka) {

    /** D4/D5/D7: listener host, and one port per sensor type. */
    public record Udp(String host, List<Listener> listeners, int logPayloadMaxLength) {
    }

    /**
     * D7: the listening port decides the sensor type. D42: it also decides the unit stored with every reading
     * received on it (CELSIUS for temperature, PERCENT for humidity by default).
     */
    public record Listener(String sensorType, int port, String unit) {
        public Listener {
            if (sensorType == null || sensorType.isBlank() || unit == null || unit.isBlank()) {
                throw new IllegalArgumentException(
                        "Each warehouse.udp.listeners[n] needs sensor-type and unit (port " + port + ")");
            }
        }
    }

    /**
     * D19 and the Kafka-step decisions: poll interval, batch 200, 10 s stuck timeout.
     * Review F2: a retryable failure is retried with an exponential backoff (initial, doubling, capped at max)
     * until it succeeds; a row older than giveUpAfter is marked failed instead. giveUpAfter null = never give up.
     */
    public record Outbox(Duration pollInterval, int batchSize, Duration retryInitialBackoff,
                         Duration retryMaxBackoff, Duration giveUpAfter, Duration stuckTimeout) {
    }

    /** Topic per sensor type (readings_sensor_&lt;type&gt;_topic) and its DLQ (topic + "_dlq"). */
    public record Kafka(String topicPattern, String dlqSuffix, int partitions, short replicas) {
    }
}
