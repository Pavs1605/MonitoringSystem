package com.monitoring.warehouse.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monitoring.warehouse.dto.ParsedPacket;
import com.monitoring.warehouse.exception.InvalidPacketException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

/** D38: unit tests for parsing (D8 strict format, D31 decimals, D9(c) numeric value). */
class PacketParserTest {

    private final PacketParser parser = new PacketParser();

    @Test
    void parsesBriefFormatWithInteger() {
        assertThat(parser.parse("sensor_id=t1; value=30")).isEqualTo(new ParsedPacket("t1", "30"));
    }

    @Test
    void parsesDecimalValue() {
        assertThat(parser.parse("sensor_id=h1; value=23.5")).isEqualTo(new ParsedPacket("h1", "23.5"));
    }

    @Test
    void parsesNegativeValue() {
        assertThat(parser.parse("sensor_id=t2; value=-4")).isEqualTo(new ParsedPacket("t2", "-4"));
    }

    @ParameterizedTest // D8: netcat / echo add a line ending (\n on Linux/macOS, \r\n on Windows)
    @ValueSource(strings = {
            "sensor_id=t1; value=30\n",
            "sensor_id=t1; value=30\r\n",
            "sensor_id=t1; value=30\r",
            "sensor_id=t1; value=30 \n"     // trailing space before the newline
    })
    void acceptsTrailingLineEndingFromNetcat(String payload) {
        assertThat(parser.parse(payload)).isEqualTo(new ParsedPacket("t1", "30"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "sensor_id=t1;value=30",         // missing space
            "sensor_id=t1;  value=30",       // two spaces
            "value=30; sensor_id=t1",        // wrong order
            "sensor_id=; value=30",          // empty id
            "sensor_id=t1; value=",          // empty value
            "sensor_id=t1; value=hot",       // text value (D9c)
            "sensor_id=t1; value=30.",       // incomplete decimal
            "sensor_id=t1; value=3,5",       // comma decimal
            "sensor_id=t1; value=30; x=1",   // extra field
            "sensor_id=t1; value=null",   // extra field
            "sensor_id=t1;",
            "garbage"
    })
    void rejectsAnythingElse(String payload) {
        assertThatThrownBy(() -> parser.parse(payload)).isInstanceOf(InvalidPacketException.class);
    }
}
