package com.monitoring.central.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

/** D27: supported units and conversions. */
class UnitTest {

    @Test
    void parsesKnownUnitsIgnoringCase() {
        assertThat(Unit.parse("celsius")).contains(Unit.CELSIUS);
        assertThat(Unit.parse(" FAHRENHEIT ")).contains(Unit.FAHRENHEIT);
        assertThat(Unit.parse("PERCENT")).contains(Unit.PERCENT);
    }

    @Test
    void unknownOrMissingUnitIsEmpty() {
        assertThat(Unit.parse("KELVIN")).isEmpty();
        assertThat(Unit.parse(null)).isEmpty();
    }

    @Test
    void convertsBetweenCelsiusAndFahrenheit() {
        assertThat(Unit.FAHRENHEIT.convert(new BigDecimal("95"), Unit.CELSIUS)).hasValueSatisfying(
                v -> assertThat(v).isEqualByComparingTo("35"));
        assertThat(Unit.CELSIUS.convert(new BigDecimal("35"), Unit.FAHRENHEIT)).hasValueSatisfying(
                v -> assertThat(v).isEqualByComparingTo("95"));
    }

    @Test
    void sameUnitIsUnchanged() {
        assertThat(Unit.PERCENT.convert(new BigDecimal("40"), Unit.PERCENT)).contains(new BigDecimal("40"));
    }

    @Test
    void differentKindsCannotBeConverted() {
        assertThat(Unit.PERCENT.convert(BigDecimal.TEN, Unit.CELSIUS)).isEmpty();
    }
}
