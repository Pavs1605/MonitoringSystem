package com.monitoring.sensors.temperature.udp;

/** Builds the payload in the exact syntax of the brief, e.g. {@code sensor_id=t1; value=30} (D4, D11). */
public final class PayloadFormatter {

    private PayloadFormatter() {
    }

    public static String format(String sensorId, int value) {
        return "sensor_id=" + sensorId + "; value=" + value;
    }
}
