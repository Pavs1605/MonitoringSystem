package com.monitoring.warehouse;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Warehouse Service (D1): receives sensor readings over UDP, stores each reading with an
 * outbox row, and publishes outbox rows to Kafka. See architecture.md for the decision log.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class WarehouseApplication {

    public static void main(String[] args) {
        SpringApplication.run(WarehouseApplication.class, args);
    }
}
