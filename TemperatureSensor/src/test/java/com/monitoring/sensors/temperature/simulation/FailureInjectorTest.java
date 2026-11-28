package com.monitoring.sensors.temperature.simulation;

import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class FailureInjectorTest {

    @Test
    void rateZeroNeverFails() {
        FailureInjector injector = new FailureInjector(0.0, new Random(1));

        assertThat(IntStream.range(0, 10_000).noneMatch(i -> injector.shouldFail())).isTrue();
    }

    @Test
    void rateOneAlwaysFails() {
        FailureInjector injector = new FailureInjector(1.0, new Random(1));

        assertThat(IntStream.range(0, 10_000).allMatch(i -> injector.shouldFail())).isTrue();
    }

    @Test
    void tenPercentRateFailsRoughlyOneInTen() {
        FailureInjector injector = new FailureInjector(0.1, new Random(1));

        long failures = IntStream.range(0, 100_000).filter(i -> injector.shouldFail()).count();

        assertThat(failures).isBetween(9_000L, 11_000L);
    }
}
