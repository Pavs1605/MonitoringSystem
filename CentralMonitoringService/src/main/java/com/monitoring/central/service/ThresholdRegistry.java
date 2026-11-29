package com.monitoring.central.service;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.monitoring.central.config.CentralProperties;
import com.monitoring.central.config.CentralProperties.DefaultThreshold;
import com.monitoring.central.config.CentralProperties.Threshold;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * D25/D38: thresholds are looked up as
 * <ol>
 *   <li>an override for "&lt;warehouseId&gt;:&lt;sensorId&gt;", if configured;</li>
 *   <li>otherwise the required default for the reading's sensor type (e.g. TEMPERATURE).</li>
 * </ol>
 * Defaults are mandatory: the service does not start without at least one, or with an incomplete or duplicate entry.
 */
@Slf4j
@Component
public class ThresholdRegistry {

    private final Map<String, DefaultThreshold> defaultsByType;
    private final Map<String, Threshold> overridesByKey;

    public ThresholdRegistry(CentralProperties properties) {
        CentralProperties.Thresholds thresholds = properties.thresholds();
        List<DefaultThreshold> defaults = thresholds == null || thresholds.defaults() == null
                ? List.of() : thresholds.defaults();
        List<Threshold> overrides = thresholds == null || thresholds.overrides() == null
                ? List.of() : thresholds.overrides();

        if (defaults.isEmpty()) {
            throw new IllegalStateException(
                    "central.thresholds.defaults must define a threshold for at least one sensor type");
        }
        defaults.forEach(ThresholdRegistry::validate);
        overrides.forEach(ThresholdRegistry::validate);

        this.defaultsByType = defaults.stream().collect(Collectors.toUnmodifiableMap(
                d -> typeKey(d.sensorType()), Function.identity(), (a, b) -> {
                    throw new IllegalStateException("Duplicate default threshold for sensor type " + a.sensorType());
                }));
        this.overridesByKey = overrides.stream().collect(Collectors.toUnmodifiableMap(
                t -> key(t.warehouseId(), t.sensorId()), Function.identity(), (a, b) -> {
                    throw new IllegalStateException(
                            "Duplicate threshold override for " + a.warehouseId() + ":" + a.sensorId());
                }));

        defaultsByType.values().forEach(d -> log.info("Default threshold {} = {} {}", d.sensorType(), d.value(), d.unit()));
        overridesByKey.values().forEach(t -> log.info("Threshold override {}:{} = {} {}",
                t.warehouseId(), t.sensorId(), t.value(), t.unit()));
    }

    /** The override for this warehouse + sensor, else the default for its sensor type; empty if neither exists. */
    public Optional<Threshold> find(String warehouseId, String sensorId, String sensorType) {
        Threshold override = overridesByKey.get(key(warehouseId, sensorId));
        if (override != null) {
            return Optional.of(override);
        }
        return Optional.ofNullable(defaultsByType.get(typeKey(sensorType)))
                .map(d -> new Threshold(warehouseId, sensorId, d.value(), d.unit()));
    }

    private static void validate(DefaultThreshold d) {
        if (d.sensorType() == null || d.sensorType().isBlank() || d.value() == null || d.unit() == null) {
            throw new IllegalStateException("Incomplete default threshold (sensor-type, value and unit are required): " + d);
        }
    }

    private static void validate(Threshold t) {
        if (t.warehouseId() == null || t.warehouseId().isBlank() || t.sensorId() == null || t.sensorId().isBlank()
                || t.value() == null || t.unit() == null) {
            throw new IllegalStateException(
                    "Incomplete threshold override (warehouse-id, sensor-id, value and unit are required): " + t);
        }
    }

    private static String key(String warehouseId, String sensorId) {
        return warehouseId + ":" + sensorId;
    }

    private static String typeKey(String sensorType) {
        return sensorType == null ? "" : sensorType.trim().toUpperCase(Locale.ROOT);
    }
}
