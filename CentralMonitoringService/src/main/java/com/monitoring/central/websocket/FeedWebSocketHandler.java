package com.monitoring.central.websocket;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Mono;

/** D8/D22: WebFlux WebSocket handler; streams the live feed (JSON text messages, D7) to each client. */
@Slf4j
@Component
public class FeedWebSocketHandler implements WebSocketHandler {

    private final LiveFeed feed;

    public FeedWebSocketHandler(LiveFeed feed) {
        this.feed = feed;
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        log.info("Feed client connected: {}", session.getId());
        return session.send(feed.messages().map(session::textMessage))
                .and(session.receive().then()) // completes when the client closes
                .doFinally(signal -> log.info("Feed client disconnected: {} ({})", session.getId(), signal));
    }
}
