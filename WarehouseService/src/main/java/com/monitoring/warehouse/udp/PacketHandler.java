package com.monitoring.warehouse.udp;

import java.time.Instant;

import com.monitoring.warehouse.config.WarehouseProperties;
import com.monitoring.warehouse.config.WarehouseProperties.Listener;
import com.monitoring.warehouse.exception.InvalidPacketException;
import com.monitoring.warehouse.service.PacketValidator;
import com.monitoring.warehouse.service.ReadingService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

/**
 * D6: one shared handler for every listener; the listener passes itself, for its sensor type (D7) and unit (D42).
 *
 * <p>Per packet: stamp received time (D13) -> validate (D9) -> save on a virtual thread (D22).
 * Any error is caught per packet by onErrorResume inside flatMap (D24), so one bad packet or one
 * failed save never terminates the listener stream. D25: both calls live inside an inner Mono,
 * so their exceptions reach onErrorResume.
 */
@Slf4j
@Component
public class PacketHandler {

    private final PacketValidator validator;
    private final ReadingService readingService;
    private final Scheduler blockingScheduler;
    private final int logPayloadMaxLength;

    public PacketHandler(PacketValidator validator, ReadingService readingService,
                         Scheduler blockingScheduler, WarehouseProperties properties) {
        this.validator = validator;
        this.readingService = readingService;
        this.blockingScheduler = blockingScheduler;
        this.logPayloadMaxLength = properties.udp().logPayloadMaxLength();
    }

    /** Turns the stream of payloads from one listener into a stream that never errors. */
    public Flux<Void> handle(Flux<String> payloads, Listener listener) {
        return payloads.flatMap(payload -> handleOne(payload, listener, Instant.now()));
    }

    Mono<Void> handleOne(String payload, Listener listener, Instant receivedAt) {
        String sensorType = listener.sensorType();
        // Validation is cheap and runs on the event loop; the blocking save is moved to a virtual thread.
        return Mono.fromCallable(() -> validator.validate(payload, listener, receivedAt))
                .flatMap(valid -> Mono.fromCallable(() -> readingService.save(valid))
                        .subscribeOn(blockingScheduler))
                .doOnNext(id -> log.info("Stored {} reading {} : {}", sensorType, id, payload.strip()))
                .then()
                .onErrorResume(InvalidPacketException.class, e -> {
                    // D11: drop, WARN with truncated payload, stream continues
                    log.warn("Dropped invalid packet on {} port ({}): '{}'", sensorType, e.getMessage(), truncate(payload));
                    return Mono.empty();
                })
                .onErrorResume(e -> {
                    // D24: save failed, transaction rolled back, packet dropped, stream continues
                    log.warn("Failed to store packet on {} port: '{}'", sensorType, truncate(payload), e);
                    return Mono.empty();
                });
    }

    private String truncate(String payload) {
        if (payload == null) {
            return "";
        }
        String clean = payload.strip();
        return clean.length() <= logPayloadMaxLength ? clean : clean.substring(0, logPayloadMaxLength) + "...";
    }
}
