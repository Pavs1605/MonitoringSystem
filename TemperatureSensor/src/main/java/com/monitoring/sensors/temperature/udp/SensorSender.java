package com.monitoring.sensors.temperature.udp;

import com.monitoring.sensors.temperature.config.SensorConfig;
import com.monitoring.sensors.temperature.simulation.FailureInjector;
import com.monitoring.sensors.temperature.simulation.SimulatedSendFailureException;
import com.monitoring.sensors.temperature.simulation.ValueGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.udp.UdpClient;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * One simulated sensor: a {@code Flux.interval} stream (D22) that, on every tick, produces the
 * next value (D16/D23/D31/D38), formats it (D4) and sends it as one UDP datagram to
 * localhost:port through a Reactor Netty {@link UdpClient} (D2, D17, D19).
 *
 * <p>Errors - simulated (D32) or real - are logged at ERROR and the stream carries on with the
 * next tick (D18).
 */
public class SensorSender {

    /** D19: the destination host is fixed to localhost. */
    public static final String HOST = "localhost";

    private static final Logger log = LoggerFactory.getLogger(SensorSender.class);
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final SensorConfig config;
    private final ValueGenerator generator;
    private final FailureInjector failureInjector;
    private final Clock clock;

    public SensorSender(SensorConfig config, ValueGenerator generator, FailureInjector failureInjector, Clock clock) {
        this.config = config;
        this.generator = generator;
        this.failureInjector = failureInjector;
        this.clock = clock;
    }

    /**
     * Connects the UDP client and starts sending. The returned Flux emits one {@link SendResult}
     * per tick and runs until it is cancelled.
     */
    public Flux<SendResult> start() {
        return UdpClient.create()
                .host(HOST)
                .port(config.port())
                .connect()
                .doOnNext(c -> log.info("Sensor {} started: sending to {}:{} every {} ms",
                        config.sensorId(), HOST, config.port(), config.intervalMs()))
                .flatMapMany(connection -> Flux.interval(Duration.ZERO, Duration.ofMillis(config.intervalMs()))
                        // If a send is ever slower than the interval, skip ticks instead of queueing them.
                        .onBackpressureDrop(tick -> log.warn("Sensor {} skipped tick {} (previous send still running)",
                                config.sensorId(), tick))
                        .concatMap(tick -> sendOne(connection, tick))
                        .doFinally(signal -> connection.dispose()));
    }

    private Mono<SendResult> sendOne(Connection connection, long tick) {
        return Mono.defer(() -> {
            int value = generator.next();
            String payload = PayloadFormatter.format(config.sensorId(), value);

            Mono<Void> send = failureInjector.shouldFail()
                    ? Mono.error(new SimulatedSendFailureException(config.sensorId()))
                    : connection.outbound().sendString(Mono.just(payload)).then();

            return send
                    .then(Mono.fromCallable(() -> {
                        log.info("Sent [{}] to {}:{} (phase {})", payload, HOST, config.port(), generator.phase());
                        return SendResult.sent(config.sensorId(), tick, value);
                    }))
                    .onErrorResume(error -> {
                        log.error("Failed to send data from sensorId {} at {} (value {} not sent): {}",
                                config.sensorId(), LocalTime.now(clock).format(TIME), value, error.getMessage());
                        return Mono.just(SendResult.failed(config.sensorId(), tick, value));
                    });
        });
    }
}
