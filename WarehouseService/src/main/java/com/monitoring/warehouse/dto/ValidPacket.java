package com.monitoring.warehouse.dto;

import java.time.Instant;

/** A packet that passed every check (D9), ready to be stored. D42: type and unit come from its listener. */
public record ValidPacket(String sensorId, String sensorType, String value, String unit, Instant receivedAt) {
}
