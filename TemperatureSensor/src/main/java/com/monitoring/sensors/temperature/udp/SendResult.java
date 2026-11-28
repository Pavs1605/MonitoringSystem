package com.monitoring.sensors.temperature.udp;

/** Outcome of one tick of one sensor: the value was either sent or the send failed. */
public record SendResult(String sensorId, long tick, int value, boolean sent) {

    public static SendResult sent(String sensorId, long tick, int value) {
        return new SendResult(sensorId, tick, value, true);
    }

    public static SendResult failed(String sensorId, long tick, int value) {
        return new SendResult(sensorId, tick, value, false);
    }
}
