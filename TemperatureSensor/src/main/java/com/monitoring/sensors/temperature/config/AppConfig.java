package com.monitoring.sensors.temperature.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

/**
 * Reads sensor.properties (D25). Every sensor must define every setting (D24):
 * a missing key stops the app at start-up with a clear message instead of silently using a default.
 */
public record AppConfig(List<SensorConfig> sensors, int dummyReceiverPort) {

    public static final String DEFAULT_RESOURCE = "sensor.properties";

    public static AppConfig loadFromClasspath() {
        try (InputStream in = AppConfig.class.getClassLoader().getResourceAsStream(DEFAULT_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(DEFAULT_RESOURCE + " not found on the classpath");
            }
            Properties properties = new Properties();
            properties.load(in);
            return fromProperties(properties);
        } catch (IOException e) {
            throw new IllegalStateException("Could not read " + DEFAULT_RESOURCE, e);
        }
    }

    public static AppConfig fromProperties(Properties p) {
        List<String> ids = Arrays.stream(required(p, "sensors").split(","))
                .map(String::trim)
                .filter(id -> !id.isEmpty())
                .toList();
        if (ids.isEmpty()) {
            throw new IllegalArgumentException("'sensors' must list at least one sensor id");
        }

        List<SensorConfig> sensors = new ArrayList<>();
        for (String id : ids) {
            String prefix = "sensor." + id + ".";
            sensors.add(new SensorConfig(
                    id,
                    Integer.parseInt(required(p, prefix + "port")),
                    Long.parseLong(required(p, prefix + "intervalMs")),
                    Integer.parseInt(required(p, prefix + "startValue")),
                    Integer.parseInt(required(p, prefix + "variance")),
                    Integer.parseInt(required(p, prefix + "min")),
                    Integer.parseInt(required(p, prefix + "max")),
                    Integer.parseInt(required(p, prefix + "threshold")),
                    Double.parseDouble(required(p, prefix + "failureRate")),
                    Double.parseDouble(required(p, prefix + "nudgeProbability"))));
        }

        int dummyPort = Integer.parseInt(required(p, "dummy.receiver.port"));
        return new AppConfig(List.copyOf(sensors), dummyPort);
    }

    private static String required(Properties p, String key) {
        String value = p.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required property '" + key + "' in " + DEFAULT_RESOURCE);
        }
        return value.trim();
    }
}
