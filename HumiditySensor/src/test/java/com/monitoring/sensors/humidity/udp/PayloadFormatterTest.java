package com.monitoring.sensors.humidity.udp;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PayloadFormatterTest {

    @Test
    void matchesTheSyntaxFromTheBrief() {
        assertThat(PayloadFormatter.format("h1", 30)).isEqualTo("sensor_id=h1; value=30");
    }

    @Test
    void formatsNegativeValues() {
        assertThat(PayloadFormatter.format("h2", -5)).isEqualTo("sensor_id=h2; value=-5");
    }
}
