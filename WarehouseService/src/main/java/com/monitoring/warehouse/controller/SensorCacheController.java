package com.monitoring.warehouse.controller;

import java.util.Map;

import com.monitoring.warehouse.service.SensorCache;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * D34: an admin refreshes the sensor cache manually after changing the sensor table.
 * Only reloads the cache. A new sensor TYPE also needs a new UDP listener in the config,
 * so it comes with a restart, which creates its Kafka topics.
 */
@RestController
@RequestMapping("/admin/sensors")
public class SensorCacheController {

    private final SensorCache sensorCache;

    public SensorCacheController(SensorCache sensorCache) {
        this.sensorCache = sensorCache;
    }

    @PostMapping("/refresh")
    public Map<String, Object> refresh() {
        int count = sensorCache.refresh();
        return Map.of("sensors", count, "sensorTypes", sensorCache.sensorTypes());
    }
}
