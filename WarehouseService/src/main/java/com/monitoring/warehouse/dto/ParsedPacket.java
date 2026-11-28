package com.monitoring.warehouse.dto;

/** Result of parsing the brief's payload: sensor id and the value exactly as received (D33). */
public record ParsedPacket(String sensorId, String value) {
}
