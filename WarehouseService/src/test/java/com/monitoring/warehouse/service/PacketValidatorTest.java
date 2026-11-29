package com.monitoring.warehouse.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;

import com.monitoring.warehouse.config.WarehouseProperties.Listener;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.exception.InvalidPacketException;
import org.junit.jupiter.api.Test;

/** D38: unit tests for validation (D9 format and numeric value; D42 type and unit from the listener). */
class PacketValidatorTest {

    private static final Instant NOW = Instant.parse("2026-11-28T17:00:00Z");
    private static final Listener TEMPERATURE = new Listener("TEMPERATURE", 3344, "CELSIUS");
    private static final Listener HUMIDITY = new Listener("HUMIDITY", 3355, "PERCENT");

    private final PacketValidator validator = new PacketValidator(new PacketParser());

    @Test
    void takesTypeAndUnitFromTheListener() {
        assertThat(validator.validate("sensor_id=t1; value=31.5", TEMPERATURE, NOW))
                .isEqualTo(new ValidPacket("t1", "TEMPERATURE", "31.5", "CELSIUS", NOW));
        assertThat(validator.validate("sensor_id=h1; value=40", HUMIDITY, NOW))
                .isEqualTo(new ValidPacket("h1", "HUMIDITY", "40", "PERCENT", NOW));
    }

    @Test
    void anySensorIdIsAcceptedOnAPort() { // D42: no allow-list
        assertThat(validator.validate("sensor_id=t9; value=31", TEMPERATURE, NOW).sensorId()).isEqualTo("t9");
    }

    @Test
    void rejectsBadFormat() {
        assertThatThrownBy(() -> validator.validate("sensor_id=t1; value=hot", TEMPERATURE, NOW))
                .isInstanceOf(InvalidPacketException.class);
    }

    @Test
    void listenerWithoutUnitIsRejectedAtStartup() { // D42: fail fast on a config typo
        assertThatThrownBy(() -> new Listener("TEMPERATURE", 3344, " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sensor-type and unit");
    }
}
