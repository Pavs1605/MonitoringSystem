package com.monitoring.warehouse.service;

import java.time.Instant;

import com.monitoring.warehouse.dto.ParsedPacket;
import com.monitoring.warehouse.dto.SensorInfo;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.exception.InvalidPacketException;
import org.springframework.stereotype.Component;

/**
 * D9: validation in code, before anything is saved:
 * (a) format (via {@link PacketParser}),
 * (b) the sensor exists in the in-memory sensor cache (D30) and its type matches the listening port (D7),
 * (c) the value type matches what the sensor expects (numeric, enforced by the parser).
 * No min/max range check (D10).
 */
@Component
public class PacketValidator {

    private final PacketParser parser;
    private final SensorCache sensorCache;

    public PacketValidator(PacketParser parser, SensorCache sensorCache) {
        this.parser = parser;
        this.sensorCache = sensorCache;
    }

    public ValidPacket validate(String payload, String listenerSensorType, Instant receivedAt) {
        ParsedPacket parsed = parser.parse(payload);
        SensorInfo sensor = sensorCache.find(parsed.sensorId())
                .orElseThrow(() -> new InvalidPacketException("unknown sensor '" + parsed.sensorId() + "'"));
        if (!sensor.sensorType().equalsIgnoreCase(listenerSensorType)) {
            throw new InvalidPacketException("sensor '" + parsed.sensorId() + "' is " + sensor.sensorType()
                    + " but arrived on the " + listenerSensorType + " port");
        }
        return new ValidPacket(parsed.sensorId(), parsed.value(), receivedAt);
    }
}
