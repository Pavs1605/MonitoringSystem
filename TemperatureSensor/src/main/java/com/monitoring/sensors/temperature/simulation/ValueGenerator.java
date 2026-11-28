package com.monitoring.sensors.temperature.simulation;

import com.monitoring.sensors.temperature.config.SensorConfig;

import java.util.random.RandomGenerator;

/**
 * Produces the next integer reading of one sensor (D8-D11, D14-D16, D23, D30, D31, D38).
 *
 * <p>Cycle:
 * <ol>
 *   <li>Start at {@code startValue}.</li>
 *   <li><b>RISING</b>: each tick moves by exactly +variance or -variance (D38). +variance is
 *       chosen with probability {@code nudgeProbability} (e.g. 70%), -variance otherwise, until
 *       the value reaches the peak = threshold + variance (or max if that is lower).</li>
 *   <li><b>FALLING</b>: same step size, odds reversed: -variance with probability
 *       {@code nudgeProbability}, until the value is back at (or below) {@code startValue}.
 *       No abrupt jump (D31).</li>
 *   <li>Repeat.</li>
 * </ol>
 *
 * <p>Every value is clamped to [min, max] (D10), so a step can be smaller than variance only
 * when it hits a limit.
 *
 * <p>Not thread-safe; each sensor owns one instance and calls it from its own stream.
 */
public class ValueGenerator {

    public enum Phase { RISING, FALLING }

    private final SensorConfig config;
    private final RandomGenerator random;
    private final int peak;

    private Integer current; // null until the first value has been produced
    private Phase phase = Phase.RISING;

    public ValueGenerator(SensorConfig config, RandomGenerator random) {
        this.config = config;
        this.random = random;
        // If max is below threshold + variance, the peak can never be reached, so cap it at max.
        this.peak = Math.min(config.peak(), config.max());
    }

    /** Returns the next reading. The very first call returns the start value. */
    public int next() {
        if (current == null) {
            current = config.startValue();
            return current;
        }

        int variance = config.variance();
        boolean towardsTarget = random.nextDouble() < config.nudgeProbability();
        int direction = (phase == Phase.RISING) ? +1 : -1;
        int step = (towardsTarget ? direction : -direction) * variance;

        current = clamp(current + step);

        if (phase == Phase.RISING && current >= peak) {
            phase = Phase.FALLING;
        } else if (phase == Phase.FALLING && current <= config.startValue()) {
            phase = Phase.RISING;
        }
        return current;
    }

    public Phase phase() {
        return phase;
    }

    private int clamp(int value) {
        return Math.max(config.min(), Math.min(config.max(), value));
    }
}
