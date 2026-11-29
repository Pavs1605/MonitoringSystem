package com.monitoring.warehouse.service;

import java.time.Instant;

import com.monitoring.warehouse.config.WarehouseProperties.Listener;
import com.monitoring.warehouse.dto.ParsedPacket;
import com.monitoring.warehouse.dto.ValidPacket;
import org.springframework.stereotype.Component;

/**
 * D9: validation in code, before anything is saved: (a) format and (c) numeric value, both via {@link PacketParser}.
 * D42: there is no sensor allow-list any more; the listener the packet arrived on gives its sensor type (D7)
 * and unit. No min/max range check (D10).
 */
@Component
public class PacketValidator {

    private final PacketParser parser;

    public PacketValidator(PacketParser parser) {
        this.parser = parser;
    }

    public ValidPacket validate(String payload, Listener listener, Instant receivedAt) {
        ParsedPacket parsed = parser.parse(payload);
        return new ValidPacket(parsed.sensorId(), listener.sensorType(), parsed.value(), listener.unit(), receivedAt);
    }
}
