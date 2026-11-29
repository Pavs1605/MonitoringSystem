package com.monitoring.central.service;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.Locale;
import java.util.Optional;

/**
 * D27: supported units. A reading is converted to the threshold's unit only for the threshold check.
 * Units of different kinds (e.g. PERCENT vs CELSIUS) cannot be converted.
 */
public enum Unit {
    CELSIUS(Kind.TEMPERATURE),
    FAHRENHEIT(Kind.TEMPERATURE),
    PERCENT(Kind.HUMIDITY);

    private enum Kind { TEMPERATURE, HUMIDITY }

    private static final BigDecimal NINE = BigDecimal.valueOf(9);
    private static final BigDecimal FIVE = BigDecimal.valueOf(5);
    private static final BigDecimal THIRTY_TWO = BigDecimal.valueOf(32);

    private final Kind kind;

    Unit(Kind kind) {
        this.kind = kind;
    }

    /** Parses a unit name sent by the warehouse; empty for an unknown unit. */
    public static Optional<Unit> parse(String name) {
        if (name == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Unit.valueOf(name.trim().toUpperCase(Locale.ROOT)));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    /** Converts value from this unit to target; empty when the two units are of different kinds. */
    public Optional<BigDecimal> convert(BigDecimal value, Unit target) {
        if (this == target) {
            return Optional.of(value);
        }
        if (kind != target.kind) {
            return Optional.empty();
        }
        if (this == CELSIUS && target == FAHRENHEIT) {
            return Optional.of(value.multiply(NINE).divide(FIVE, MathContext.DECIMAL64).add(THIRTY_TWO));
        }
        // FAHRENHEIT -> CELSIUS
        return Optional.of(value.subtract(THIRTY_TWO).multiply(FIVE).divide(NINE, MathContext.DECIMAL64));
    }
}
