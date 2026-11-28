package com.monitoring.warehouse.dto;

import java.time.Instant;

/** A packet that passed every check (D9), ready to be stored. */
public record ValidPacket(String sensorId, String value, Instant receivedAt) {
}
