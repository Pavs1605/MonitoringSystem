package com.monitoring.central.websocket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monitoring.central.dto.FeedMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * D22: the bridge between the blocking Kafka listener and the WebFlux WebSocket.
 * The listener emits each READING/ALARM into a Reactor sink; every connected client subscribes to it.
 *
 * <ul>
 *   <li>D35: multicast, so every client gets every message.</li>
 *   <li>D4: best effort. With no client connected the message is dropped from the feed (logs and Kafka
 *       still have it); a client too slow to keep up misses messages instead of slowing Central down.</li>
 *   <li>Emitting never blocks. {@code synchronized} keeps emits serialized when several consumer
 *       threads are configured (a sink must not be called from two threads at once).</li>
 * </ul>
 */
@Slf4j
@Component
public class LiveFeed {

    private final Sinks.Many<String> sink = Sinks.many().multicast().directBestEffort();
    private final ObjectMapper objectMapper;

    public LiveFeed(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public synchronized void publish(FeedMessage message) {
        Sinks.EmitResult result = sink.tryEmitNext(toJson(message));
        if (result.isFailure()) {
            log.debug("Feed message {} not delivered: {}", message.readingId(), result);
        }
    }

    public Flux<String> messages() {
        return sink.asFlux();
    }

    private String toJson(FeedMessage message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialise feed message " + message.readingId(), e);
        }
    }
}
