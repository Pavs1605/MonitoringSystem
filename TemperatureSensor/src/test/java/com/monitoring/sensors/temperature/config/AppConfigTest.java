package com.monitoring.sensors.temperature.config;

import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AppConfigTest {

    private static Properties validProperties() {
        Properties p = new Properties();
        p.setProperty("sensors", "t1, t2");
        for (String id : new String[]{"t1", "t2"}) {
            p.setProperty("sensor." + id + ".port", "3344");
            p.setProperty("sensor." + id + ".intervalMs", "1000");
            p.setProperty("sensor." + id + ".startValue", "30");
            p.setProperty("sensor." + id + ".variance", "3");
            p.setProperty("sensor." + id + ".min", "0");
            p.setProperty("sensor." + id + ".max", "60");
            p.setProperty("sensor." + id + ".threshold", "35");
            p.setProperty("sensor." + id + ".failureRate", "0.1");
            p.setProperty("sensor." + id + ".nudgeProbability", "0.7");
        }
        p.setProperty("dummy.receiver.port", "13344");
        return p;
    }

    @Test
    void readsEverySensorWithItsOwnSettings() {
        Properties p = validProperties();
        p.setProperty("sensor.t2.intervalMs", "1500");

        AppConfig config = AppConfig.fromProperties(p);

        assertThat(config.sensors()).extracting(SensorConfig::sensorId).containsExactly("t1", "t2");
        assertThat(config.sensors().get(1).intervalMs()).isEqualTo(1500);
        assertThat(config.sensors().get(0).peak()).isEqualTo(38);
        assertThat(config.dummyReceiverPort()).isEqualTo(13344);
    }

    @Test
    void missingPerSensorSettingIsRejected() {
        Properties p = validProperties();
        p.remove("sensor.t2.variance");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sensor.t2.variance");
    }

    @Test
    void startValueOutsideBoundsIsRejected() {
        Properties p = validProperties();
        p.setProperty("sensor.t1.startValue", "99");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("startValue");
    }

    @Test
    void failureRateAboveOneIsRejected() {
        Properties p = validProperties();
        p.setProperty("sensor.t1.failureRate", "1.5");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failureRate");
    }

    @Test
    void missingNudgeProbabilityIsRejected() {
        Properties p = validProperties();
        p.remove("sensor.t1.nudgeProbability");

        assertThatThrownBy(() -> AppConfig.fromProperties(p))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sensor.t1.nudgeProbability");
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
