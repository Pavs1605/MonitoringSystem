package com.monitoring.sensors.temperature.simulation;

/** Raised instead of sending when {@link FailureInjector} decides a send fails (D32). */
public class SimulatedSendFailureException extends RuntimeException {

    public SimulatedSendFailureException(String sensorId) {
        super("Simulated send failure for sensor " + sensorId);
    }
}
