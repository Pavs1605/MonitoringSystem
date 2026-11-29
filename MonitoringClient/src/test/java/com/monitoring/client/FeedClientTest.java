package com.monitoring.client;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ServerSocket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

/** Central D10/D11: receives messages, reconnects after a drop with fresh retries, gives up after 3 retries. */
class FeedClientTest {

    private static final Duration FAST = Duration.ofMillis(50);

    @Test
    void logsEveryMessageAndReconnectsWithFreshRetriesAfterEachDrop() {
        AtomicInteger connections = new AtomicInteger();
        // Each connection sends one message and then closes: the client must reconnect every time.
        DisposableServer server = HttpServer.create().port(0)
                .route(routes -> routes.ws("/ws/readings", (in, out) -> {
                    int n = connections.incrementAndGet();
                    return out.sendString(Flux.just("message-" + n)).then();
                }))
                .bindNow();
        List<String> received = new CopyOnWriteArrayList<>();
        URI url = URI.create("ws://localhost:" + server.port() + "/ws/readings");

        // Stop the server after 5 connections: the client then fails 3 retries in a row and gives up.
        Flux.interval(Duration.ofMillis(10)).filter(i -> connections.get() >= 5).next()
                .subscribe(i -> server.dispose());

        new FeedClient(url, 3, FAST, received::add).run().block(Duration.ofSeconds(20));

        // 5 connections means 4 reconnects, more than 3: the count was reset after each successful connect.
        assertThat(connections.get()).isGreaterThanOrEqualTo(5);
        assertThat(received).contains("message-1", "message-2", "message-3", "message-4", "message-5");
    }

    @Test
    void givesUpAfterThreeRetriesWhenCentralIsNotUp() throws Exception {
        int freePort;
        try (ServerSocket socket = new ServerSocket(0)) {
            freePort = socket.getLocalPort();
        }
        long start = System.nanoTime();

        new FeedClient(URI.create("ws://localhost:" + freePort + "/ws/readings"), 3, FAST, text -> { })
                .run().block(Duration.ofSeconds(10));

        // backoff 50 + 100 + 200 ms = 350 ms, then it stops (run() completes instead of hanging)
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(350));
    }
}
