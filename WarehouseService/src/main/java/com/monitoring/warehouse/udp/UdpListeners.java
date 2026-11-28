package com.monitoring.warehouse.udp;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import com.monitoring.warehouse.config.WarehouseProperties;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;

/**
 * D4: one UDP listener per configured sensor type (temperature 3344, humidity 3355), via Reactor Netty.
 * D5: host and ports come from configuration.
 * D36: if a port fails to bind, the error is logged and the service keeps running with the others.
 */
@Slf4j
@Component
public class UdpListeners {

    private final WarehouseProperties properties;
    private final PacketHandler handler;
    private final Map<String, Connection> connections = new ConcurrentHashMap<>();

    public UdpListeners(WarehouseProperties properties, PacketHandler handler) {
        this.properties = properties;
        this.handler = handler;
    }

    /** Bind after startup, so the sensor cache is loaded before the first packet arrives. */
    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        String host = properties.udp().host();
        List<WarehouseProperties.Listener> listeners = properties.udp().listeners();
        Flux.fromIterable(listeners)
                .flatMap(listener -> bind(host, listener)
                        .onErrorResume(e -> {
                            log.error("Could not bind {} listener on {}:{} - continuing without it",
                                    listener.sensorType(), host, listener.port(), e);
                            return Mono.empty();
                        }))
                .collectList()
                .block();
    }

    private Mono<Connection> bind(String host, WarehouseProperties.Listener listener) {
        return UdpServer.create()
                .host(host)
                .port(listener.port())
                .handle((in, out) -> handler.handle(
                        in.receive().asString(StandardCharsets.UTF_8), listener.sensorType()))
                .bind()
                .<Connection>map(connection -> connection)
                .doOnNext(connection -> {
                    connections.put(listener.sensorType(), connection);
                    log.info("{} listener bound on {}", listener.sensorType(), connection.address());
                });
    }

    /** Bound connections by sensor type (used by tests to find ephemeral ports). */
    public Map<String, Connection> connections() {
        return Map.copyOf(connections);
    }

    @PreDestroy
    public void stop() {
        connections.values().forEach(Connection::disposeNow);
    }
}
