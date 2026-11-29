package com.monitoring.client;

import static org.assertj.core.api.Assertions.assertThatCode;

import java.net.ServerSocket;
import java.net.URI;
import java.time.Duration;

import org.junit.jupiter.api.Test;

class MonitoringClientAppTest {

    @Test
    void runReturnsAfterTheRetriesWhenCentralIsNotUp() throws Exception {
        int freePort;
        try (ServerSocket socket = new ServerSocket(0)) {
            freePort = socket.getLocalPort();
        }
        URI url = URI.create("ws://localhost:" + freePort + "/ws/readings");

        assertThatCode(() -> MonitoringClientApp.run(new ClientConfig(url),
                new FeedClient(url, 3, Duration.ofMillis(10), text -> { })))
                .doesNotThrowAnyException();
    }
}
