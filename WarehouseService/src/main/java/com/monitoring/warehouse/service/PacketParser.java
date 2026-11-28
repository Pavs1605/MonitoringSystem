package com.monitoring.warehouse.service;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.monitoring.warehouse.dto.ParsedPacket;
import com.monitoring.warehouse.exception.InvalidPacketException;
import org.springframework.stereotype.Component;

/**
 * D8: strict brief format {@code sensor_id=<id>; value=<number>}.
 * D31: the number may be an integer or a decimal (e.g. 23.5).
 * D9(c): the value must be numeric for the current sensor types; anything else is rejected.
 */
@Component
public class PacketParser {

    private static final Pattern FORMAT =
            Pattern.compile("^sensor_id=([A-Za-z0-9_-]+); value=(-?\\d+(?:\\.\\d+)?)$");

    public ParsedPacket parse(String payload) {
        if (payload == null) {
            throw new InvalidPacketException("empty payload");
        }
        // Tools like netcat / echo add a trailing newline; it is not part of the brief's format.
        String trimmed = payload.strip();
        Matcher m = FORMAT.matcher(trimmed);
        if (!m.matches()) {
            throw new InvalidPacketException("payload does not match 'sensor_id=<id>; value=<number>'");
        }
        return new ParsedPacket(m.group(1), m.group(2));
    }
}
