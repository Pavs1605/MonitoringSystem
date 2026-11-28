package com.monitoring.sensors.temperature.simulation;

import java.util.random.RandomGenerator;

/**
 * Decides whether a send should fail on purpose, to mimic a real sensor that sometimes
 * cannot send (D32). A rate of 0 means it never fails; there is no separate on/off flag.
 */
public class FailureInjector {

    private final double failureRate;
    private final RandomGenerator random;

    public FailureInjector(double failureRate, RandomGenerator random) {
        this.failureRate = failureRate;
        this.random = random;
    }

    public boolean shouldFail() {
        return failureRate > 0.0 && random.nextDouble() < failureRate;
    }
}
