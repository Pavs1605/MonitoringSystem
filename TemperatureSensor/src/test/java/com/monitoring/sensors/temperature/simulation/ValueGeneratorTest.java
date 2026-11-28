package com.monitoring.sensors.temperature.simulation;

import com.monitoring.sensors.temperature.config.SensorConfig;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class ValueGeneratorTest {

    private static SensorConfig sensor(int start, int variance, int min, int max, int threshold) {
        return new SensorConfig("t1", 3344, 1000, start, variance, min, max, threshold, 0.0, 0.7);
    }

    @Test
    void firstValueIsTheStartValue() {
        ValueGenerator generator = new ValueGenerator(sensor(30, 3, 0, 60, 35), new Random(1));

        assertThat(generator.next()).isEqualTo(30);
    }

    @RepeatedTest(20)
    void everyStepIsExactlyPlusOrMinusVarianceUnlessClampedAndValuesStayWithinBounds() {
        SensorConfig config = sensor(30, 4, 20, 45, 35);
        ValueGenerator generator = new ValueGenerator(config, new Random());

        int previous = generator.next();
        for (int i = 0; i < 2_000; i++) {
            int value = generator.next();
            assertThat(value).isBetween(config.min(), config.max());
            boolean clamped = value == config.min() || value == config.max();
            if (!clamped) {
                assertThat(Math.abs(value - previous)).isEqualTo(config.variance());
            }
            previous = value;
        }
    }

    @Test
    void movesTowardsTheTargetWithTheConfiguredProbability() {
        // Wide bounds and a far-away peak so the generator stays in RISING for the whole sample.
        SensorConfig config = new SensorConfig("t1", 3344, 1000, 0, 1, -1_000_000, 1_000_000, 1_000_000, 0.0, 0.7);
        ValueGenerator generator = new ValueGenerator(config, new Random(5));

        int previous = generator.next();
        int ups = 0;
        int samples = 100_000;
        for (int i = 0; i < samples; i++) {
            int value = generator.next();
            if (value > previous) {
                ups++;
            }
            previous = value;
        }
        assertThat(generator.phase()).isEqualTo(ValueGenerator.Phase.RISING);
        assertThat(ups / (double) samples).isBetween(0.68, 0.72);
    }

    @Test
    void risesAbovePeakThenWalksBackToStartAndRepeats() {
        // start 30, threshold 60, variance 20 -> peak 80 (example from architecture.md D23)
        SensorConfig config = sensor(30, 20, 0, 100, 60);
        ValueGenerator generator = new ValueGenerator(config, new Random(42));

        List<Integer> values = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            values.add(generator.next());
        }

        int firstPeakIndex = indexOfFirst(values, 0, v -> v >= config.peak());
        assertThat(firstPeakIndex).as("value reaches threshold + variance").isNotNegative();

        int backAtStartIndex = indexOfFirst(values, firstPeakIndex, v -> v <= config.startValue());
        assertThat(backAtStartIndex).as("value walks back down to the start value").isGreaterThan(firstPeakIndex);

        int secondPeakIndex = indexOfFirst(values, backAtStartIndex, v -> v >= config.peak());
        assertThat(secondPeakIndex).as("cycle repeats").isGreaterThan(backAtStartIndex);
    }

    @Test
    void fallsBackGraduallyInsteadOfJumping() {
        SensorConfig config = sensor(30, 5, 0, 100, 40);
        ValueGenerator generator = new ValueGenerator(config, new Random(7));

        int previous = generator.next();
        boolean sawFalling = false;
        for (int i = 0; i < 500; i++) {
            int value = generator.next();
            if (generator.phase() == ValueGenerator.Phase.FALLING) {
                sawFalling = true;
            }
            assertThat(previous - value).isLessThanOrEqualTo(config.variance());
            previous = value;
        }
        assertThat(sawFalling).isTrue();
    }

    @Test
    void peakIsCappedAtMaxSoTheCycleStillTurns() {
        // threshold + variance = 70 but max = 50: the value turns at 50 instead of getting stuck
        SensorConfig config = sensor(30, 20, 0, 50, 50);
        ValueGenerator generator = new ValueGenerator(config, new Random(3));

        boolean sawFalling = false;
        for (int i = 0; i < 500 && !sawFalling; i++) {
            generator.next();
            sawFalling = generator.phase() == ValueGenerator.Phase.FALLING;
        }
        assertThat(sawFalling).isTrue();
    }

    private static int indexOfFirst(List<Integer> values, int from, java.util.function.IntPredicate predicate) {
        for (int i = from; i < values.size(); i++) {
            if (predicate.test(values.get(i))) {
                return i;
            }
        }
        return -1;
    }
}
