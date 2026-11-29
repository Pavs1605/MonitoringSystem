package com.monitoring.central;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Central Monitoring Service: consumes warehouse readings from Kafka (D1, D12), checks thresholds (D2),
 * logs readings and alarms (D3) and pushes them to a WebSocket live feed (D8, D22).
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class CentralMonitoringApplication {

    public static void main(String[] args) {
        SpringApplication.run(CentralMonitoringApplication.class, args);
    }
}
