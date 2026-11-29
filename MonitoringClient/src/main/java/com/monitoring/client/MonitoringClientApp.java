package com.monitoring.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of MonitoringClient (Central D6/D9): stands in for a frontend. Connects to Central's
 * WebSocket feed and logs every READING / ALARM that arrives, until the reconnect retries run out (D10).
 */
public class MonitoringClientApp {

    private static final Logger log = LoggerFactory.getLogger(MonitoringClientApp.class);

    public static void main(String[] args) {
        ClientConfig config = ClientConfig.loadFromClasspath();
        run(config, new FeedClient(config.centralUrl()));
    }

    /** Runs the client until its retries are exhausted (D10). */
    static void run(ClientConfig config, FeedClient client) {
        log.info("MonitoringClient connecting to {}", config.centralUrl());
        // Netty threads are daemon threads, so block the main thread to keep the app alive.
        client.run().block();
        log.info("MonitoringClient stopped");
    }
}
