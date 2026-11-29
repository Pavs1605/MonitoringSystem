package com.monitoring.sensors.humidity.config;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AppConfigTest {

    private static Properties validProperties() {
        Properties p = new Properties();
        p.setProperty("sensors", "h1, h2");
        for (String id : new String[]{"h1", "h2"}) {
            p.setProperty("sensor." + id + ".port", "3355");
            p.setProperty("sensor." + id + ".intervalMs", "1000");
            p.setProperty("sensor." + id + ".startValue", "30");
            p.setProperty("sensor." + id + ".variance", "3");
            p.setProperty("sensor." + id + ".min", "0");
            p.setProperty("sensor." + id + ".max", "60");
            p.setProperty("sensor." + id + ".threshold", "35");
            p.setProperty("sensor." + id + ".failureRate", "0.1");
            p.setProperty("sensor." + id + ".nudgeProbability", "0.7");
        }
        p.setProperty("dummy.receiver.port", "13355");
        return p;
    }

    @Test
    void readsEverySensorWithItsOwnSettings() {
        Properties p = validProperties();
        p.setProperty("sensor.h2.intervalMs", "1500");

        AppConfig config = AppConfig.fromProperties(p);

        assertThat(config.sensors()).extracting(SensorConfig::sensorId).containsExactly("h1", "h2");
        assertThat(config.sensors().get(1).intervalMs()).isEqualTo(1500);
        assertThat(config.sensors().get(0).peak()).isEqualTo(38);
        assertThat(config.dummyReceiverPort()).isEqualTo(13355);
    }

    @Test
    void missingPerSensorSettingIsRejected() {
        Properties p = validProperties();
        p.remove("sensor.h2.variance");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sensor.h2.variance");
    }

    @Test
    void startValueOutsideBoundsIsRejected() {
        Properties p = validProperties();
        p.setProperty("sensor.h1.startValue", "99");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("startValue");
    }

    @Test
    void failureRateAboveOneIsRejected() {
        Properties p = validProperties();
        p.setProperty("sensor.h1.failureRate", "1.5");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failureRate");
    }

    @Test
    void missingNudgeProbabilityIsRejected() {
        Properties p = validProperties();
        p.remove("sensor.h1.nudgeProbability");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sensor.h1.nudgeProbability");
    }

    @Test
    void bundledPropertiesFileIsValid() {
        AppConfig config = AppConfig.loadFromClasspath();

        assertThat(config.sensors()).isNotEmpty();
    }

    @Test
    void emptySensorListIsRejected() {
        Properties p = validProperties();
        p.setProperty("sensors", " , ");

        assertThatThrownBy(() -> AppConfig.fromProperties(p)).hasMessageContaining("at least one sensor");
    }
}
