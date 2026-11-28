package com.monitoring.sensors.temperature.udp;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PayloadFormatterTest {

    @Test
    void matchesTheSyntaxFromTheBrief() {
        assertThat(PayloadFormatter.format("t1", 30)).isEqualTo("sensor_id=t1; value=30");
    }

    @Test
    void formatsNegativeValues() {
        assertThat(PayloadFormatter.format("t2", -5)).isEqualTo("sensor_id=t2; value=-5");
    }
}
