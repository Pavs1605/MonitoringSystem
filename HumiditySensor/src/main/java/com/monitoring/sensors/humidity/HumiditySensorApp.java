package com.monitoring.sensors.humidity;

import com.monitoring.sensors.humidity.config.AppConfig;
import com.monitoring.sensors.humidity.config.SensorConfig;
import com.monitoring.sensors.humidity.simulation.FailureInjector;
import com.monitoring.sensors.humidity.simulation.ValueGenerator;
import com.monitoring.sensors.humidity.udp.SendResult;
import com.monitoring.sensors.humidity.udp.SensorSender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;

import java.time.Clock;
import java.util.List;
import java.util.random.RandomGenerator;

/**
 * Entry point of the HumiditySensor app (D5): starts one independent sender stream per
 * configured sensor (D6, D13) and keeps running until the process is stopped.
 */
public class HumiditySensorApp {

    private static final Logger log = LoggerFactory.getLogger(HumiditySensorApp.class);

    public static void main(String[] args) {
        AppConfig config = AppConfig.loadFromClasspath();
        log.info("HumiditySensor starting with {} sensor(s)", config.sensors().size());
        config.sensors().forEach(s -> log.info("  {}", s));

        List<Flux<SendResult>> streams = config.sensors().stream()
                .map(HumiditySensorApp::createSender)
                .map(SensorSender::start)
                .toList();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> log.info("HumiditySensor stopping")));

        // Netty threads are daemon threads, so block the main thread to keep the app alive.
        Flux.merge(streams).blockLast();
    }

    private static SensorSender createSender(SensorConfig sensor) {
        // Each sensor gets its own random generators: they are not shared between streams.
        return new SensorSender(
                sensor,
                new ValueGenerator(sensor, RandomGenerator.getDefault()),
                new FailureInjector(sensor.failureRate(), RandomGenerator.getDefault()),
                Clock.systemDefaultZone());
    }
}
