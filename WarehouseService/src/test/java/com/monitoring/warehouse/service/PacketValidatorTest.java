package com.monitoring.warehouse.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Optional;

import com.monitoring.warehouse.dto.SensorInfo;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.exception.InvalidPacketException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** D38: unit tests for validation (D9: known sensor, type matches port). */
class PacketValidatorTest {

    private static final Instant NOW = Instant.parse("2026-11-28T17:00:00Z");

    private final SensorCache cache = mock(SensorCache.class);
    private final PacketValidator validator = new PacketValidator(new PacketParser(), cache);

    @BeforeEach
    void sensors() {
        when(cache.find("t1")).thenReturn(Optional.of(new SensorInfo("t1", "TEMPERATURE", "CELSIUS")));
        when(cache.find("h1")).thenReturn(Optional.of(new SensorInfo("h1", "HUMIDITY", "PERCENT")));
        when(cache.find("x9")).thenReturn(Optional.empty());
    }

    @Test
    void acceptsKnownSensorOnItsOwnPort() {
        assertThat(validator.validate("sensor_id=t1; value=31.5", "TEMPERATURE", NOW))
                .isEqualTo(new ValidPacket("t1", "31.5", NOW));
    }

    @Test
    void rejectsUnknownSensor() {
        assertThatThrownBy(() -> validator.validate("sensor_id=x9; value=31", "TEMPERATURE", NOW))
                .isInstanceOf(InvalidPacketException.class)
                .hasMessageContaining("unknown sensor");
    }

    @Test
    void rejectsSensorOnTheWrongPort() {
        assertThatThrownBy(() -> validator.validate("sensor_id=h1; value=40", "TEMPERATURE", NOW))
                .isInstanceOf(InvalidPacketException.class)
                .hasMessageContaining("HUMIDITY");
    }

    @Test
    void rejectsBadFormatBeforeLookingUpTheSensor() {
        assertThatThrownBy(() -> validator.validate("sensor_id=t1; value=hot", "TEMPERATURE", NOW))
                .isInstanceOf(InvalidPacketException.class);
    }
}
