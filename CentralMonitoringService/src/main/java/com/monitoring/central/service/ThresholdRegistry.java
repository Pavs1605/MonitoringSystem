package com.monitoring.central.service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.monitoring.central.config.CentralProperties;
import com.monitoring.central.config.CentralProperties.Threshold;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/** D25/D38: thresholds keyed by "<warehouseId>:<sensorId>"; only these pairs are threshold-checked. */
@Slf4j
@Component
public class ThresholdRegistry {

    private final Map<String, Threshold> byKey;

    public ThresholdRegistry(CentralProperties properties) {
        List<Threshold> thresholds = properties.thresholds() == null ? List.of() : properties.thresholds();
        this.byKey = thresholds.stream()
                .collect(Collectors.toUnmodifiableMap(t -> key(t.warehouseId(), t.sensorId()), Function.identity()));
        byKey.values().forEach(t -> log.info("Threshold {}:{} = {} {}",
                t.warehouseId(), t.sensorId(), t.value(), t.unit()));
    }

    public Optional<Threshold> find(String warehouseId, String sensorId) {
        return Optional.ofNullable(byKey.get(key(warehouseId, sensorId)));
    }

    private static String key(String warehouseId, String sensorId) {
        return warehouseId + ":" + sensorId;
    }
}
