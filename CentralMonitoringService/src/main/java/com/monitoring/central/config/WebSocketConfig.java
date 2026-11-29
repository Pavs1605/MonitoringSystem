package com.monitoring.central.config;

import java.util.Map;

import com.monitoring.central.websocket.FeedWebSocketHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.HandlerMapping;
import org.springframework.web.reactive.handler.SimpleUrlHandlerMapping;

/** D8/D22/D34: maps the configurable path (default /ws/readings) to the WebFlux WebSocket handler. */
@Configuration
public class WebSocketConfig {

    @Bean
    public HandlerMapping webSocketMapping(FeedWebSocketHandler handler, CentralProperties properties) {
        return new SimpleUrlHandlerMapping(Map.of(properties.websocket().path(), handler), -1);
    }
}
