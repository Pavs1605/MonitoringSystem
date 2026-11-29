package com.monitoring.central.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import com.monitoring.central.config.CentralProperties;
import com.monitoring.central.config.CentralProperties.DefaultThreshold;
import com.monitoring.central.config.CentralProperties.Threshold;
import org.junit.jupiter.api.Test;

/** D25/D38: defaults per sensor type are mandatory; overrides per warehouse + sensor are optional. */
class ThresholdRegistryTest {

    private static final DefaultThreshold TEMPERATURE =
            new DefaultThreshold("TEMPERATURE", new BigDecimal("35"), Unit.CELSIUS);

    private static ThresholdRegistry registry(List<DefaultThreshold> defaults, List<Threshold> overrides) {
        return new ThresholdRegistry(new CentralProperties(
                new CentralProperties.Kafka(List.of("t"), new CentralProperties.Retry(3, Duration.ofSeconds(3))),
                new CentralProperties.Websocket("/ws/readings"),
                new CentralProperties.Thresholds(defaults, overrides)));
    }

    @Test
    void missingDefaultsStopTheService() {
        assertThatThrownBy(() -> registry(null, null)).hasMessageContaining("central.thresholds.defaults");
        assertThatThrownBy(() -> registry(List.of(), List.of())).hasMessageContaining("central.thresholds.defaults");
    }

    @Test
    void incompleteEntriesStopTheService() {
        assertThatThrownBy(() -> registry(List.of(new DefaultThreshold("TEMPERATURE", null, Unit.CELSIUS)), null))
                .hasMessageContaining("Incomplete default threshold");
        assertThatThrownBy(() -> registry(List.of(TEMPERATURE),
                List.of(new Threshold("w1", "t1", new BigDecimal("30"), null))))
                .hasMessageContaining("Incomplete threshold override");
    }

    @Test
    void duplicatesStopTheService() {
        assertThatThrownBy(() -> registry(List.of(TEMPERATURE,
                new DefaultThreshold("temperature", BigDecimal.ONE, Unit.CELSIUS)), null))
                .hasMessageContaining("Duplicate default threshold");
    }

    @Test
    void typeDefaultAppliesToAnySensorOfThatTypeIgnoringCase() {
        assertThat(registry(List.of(TEMPERATURE), null).find("w5", "t42", "temperature"))
                .hasValueSatisfying(t -> assertThat(t.value()).isEqualByComparingTo("35"));
    }

    @Test
    void overrideWinsAndUnknownTypeHasNoThreshold() {
        ThresholdRegistry registry = registry(List.of(TEMPERATURE),
                List.of(new Threshold("w1", "t1", new BigDecimal("30"), Unit.CELSIUS)));

        assertThat(registry.find("w1", "t1", "TEMPERATURE"))
                .hasValueSatisfying(t -> assertThat(t.value()).isEqualByComparingTo("30"));
        assertThat(registry.find("w1", "p1", "PRESSURE")).isEmpty();
    }
}
