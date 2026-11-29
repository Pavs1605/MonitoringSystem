package com.monitoring.sensors.temperature.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/** D10, D24, D32, D38: every per-sensor setting is validated at start-up. */
class SensorConfigTest {

    private static SensorConfig config(String id, int port, long intervalMs, int start, int variance,
                                       int min, int max, double failureRate, double nudge) {
        return new SensorConfig(id, port, intervalMs, start, variance, min, max, 35, failureRate, nudge);
    }

    @Test
    void validConfigIsAcceptedAndPeakIsThresholdPlusVariance() {
        assertThat(config("t1", 3344, 1000, 30, 3, 0, 60, 0.1, 0.7).peak()).isEqualTo(38);
    }

    @Test
    void blankIdIsRejected() {
        assertThatThrownBy(() -> config(" ", 3344, 1000, 30, 3, 0, 60, 0.1, 0.7)).hasMessageContaining("sensorId");
    }

    @Test
    void portOutOfRangeIsRejected() {
        assertThatThrownBy(() -> config("t1", 0, 1000, 30, 3, 0, 60, 0.1, 0.7)).hasMessageContaining("port");
        assertThatThrownBy(() -> config("t1", 70000, 1000, 30, 3, 0, 60, 0.1, 0.7)).hasMessageContaining("port");
    }

    @Test
    void nonPositiveIntervalIsRejected() {
        assertThatThrownBy(() -> config("t1", 3344, 0, 30, 3, 0, 60, 0.1, 0.7)).hasMessageContaining("intervalMs");
    }

    @Test
    void nonPositiveVarianceIsRejected() {
        assertThatThrownBy(() -> config("t1", 3344, 1000, 30, 0, 0, 60, 0.1, 0.7)).hasMessageContaining("variance");
    }

    @Test
    void minAboveMaxIsRejected() {
        assertThatThrownBy(() -> config("t1", 3344, 1000, 30, 3, 70, 60, 0.1, 0.7)).hasMessageContaining("min");
    }

    @Test
    void negativeFailureRateIsRejected() {
        assertThatThrownBy(() -> config("t1", 3344, 1000, 30, 3, 0, 60, -0.1, 0.7)).hasMessageContaining("failureRate");
    }

    @Test
    void nudgeProbabilityOutOfRangeIsRejected() {
        assertThatThrownBy(() -> config("t1", 3344, 1000, 30, 3, 0, 60, 0.1, 1.5)).hasMessageContaining("nudgeProbability");
    }
}
