package com.monitoring.warehouse.service;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.monitoring.warehouse.dto.SensorInfo;
import com.monitoring.warehouse.repository.SensorRepository;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * D30: the sensor table is loaded into memory at startup; validation (D9) looks sensors up here,
 * not in the database. D34: refresh() reloads it (called from the admin endpoint).
 */
@Slf4j
@Component
public class SensorCache {

    private final SensorRepository sensorRepository;

    /** Replaced as a whole on refresh, so readers always see one consistent snapshot. */
    private volatile Map<String, SensorInfo> sensors = Map.of();

    public SensorCache(SensorRepository sensorRepository) {
        this.sensorRepository = sensorRepository;
    }

    @PostConstruct
    public void load() {
        refresh();
    }

    /** Reloads all sensors from the sensor table. Returns the number of sensors loaded. */
    public int refresh() {
        sensors = sensorRepository.findAll().stream()
                .map(s -> new SensorInfo(s.getSensorId(), s.getSensorType(), s.getUnit()))
                .collect(Collectors.toUnmodifiableMap(SensorInfo::sensorId, Function.identity()));
        log.info("Sensor cache loaded: {} sensors {}", sensors.size(), sensors.keySet());
        return sensors.size();
    }

    public Optional<SensorInfo> find(String sensorId) {
        return Optional.ofNullable(sensors.get(sensorId));
    }

    public Set<String> sensorTypes() {
        return sensors.values().stream().map(SensorInfo::sensorType).collect(Collectors.toUnmodifiableSet());
    }
}
