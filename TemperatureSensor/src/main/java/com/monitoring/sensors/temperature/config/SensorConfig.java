package com.monitoring.sensors.temperature.config;

/**
 * All settings of one simulated sensor (D13, D24: everything is per sensor, nothing implicit).
 *
 * @param sensorId    id written into the payload, e.g. "t1" (D6, D20)
 * @param port        destination UDP port on localhost (D17, D19)
 * @param intervalMs  time between two sends (D7, D22)
 * @param startValue  first value, and the value the cycle returns to (D14, D23, D31)
 * @param variance    exact step per tick (±variance) and overshoot above the threshold (D23, D30, D38)
 * @param min         lower limit, values are clamped to it (D10)
 * @param max         upper limit, values are clamped to it (D10)
 * @param threshold   mirror of the Central Monitoring Service threshold (D12)
 * @param failureRate probability 0.0 - 1.0 that a send fails on purpose, 0 = off (D32)
 * @param nudgeProbability probability 0.0 - 1.0 that a tick moves towards the current target
 *                         (up while rising, down while falling), e.g. 0.7 (D38)
 */
public record SensorConfig(
        String sensorId,
        int port,
        long intervalMs,
        int startValue,
        int variance,
        int min,
        int max,
        int threshold,
        double failureRate,
        double nudgeProbability) {

    public SensorConfig {
        if (sensorId == null || sensorId.isBlank()) {
            throw new IllegalArgumentException("sensorId must not be blank");
        }
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException(sensorId + ": port must be 1-65535 but was " + port);
        }
        if (intervalMs <= 0) {
            throw new IllegalArgumentException(sensorId + ": intervalMs must be > 0 but was " + intervalMs);
        }
        if (variance <= 0) {
            throw new IllegalArgumentException(sensorId + ": variance must be > 0 but was " + variance);
        }
        if (min > max) {
            throw new IllegalArgumentException(sensorId + ": min (" + min + ") must be <= max (" + max + ")");
        }
        if (startValue < min || startValue > max) {
            throw new IllegalArgumentException(
                    sensorId + ": startValue " + startValue + " must be within [" + min + ", " + max + "]");
        }
        if (failureRate < 0.0 || failureRate > 1.0) {
            throw new IllegalArgumentException(
                    sensorId + ": failureRate must be between 0.0 and 1.0 but was " + failureRate);
        }
        if (nudgeProbability < 0.0 || nudgeProbability > 1.0) {
            throw new IllegalArgumentException(
                    sensorId + ": nudgeProbability must be between 0.0 and 1.0 but was " + nudgeProbability);
        }
    }

    /** Peak of the rise phase: threshold + variance (D23, D30). */
    public int peak() {
        return threshold + variance;
    }
}
