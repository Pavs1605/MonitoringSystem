package com.monitoring.client;

import java.net.URI;
import java.time.Duration;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.util.retry.Retry;

/**
 * Central D6/D11: WebSocket client for Central's live feed, on Reactor Netty. Logs every message that arrives.
 *
 * <p>Central D10 reconnect rules:
 * <ul>
 *   <li>retries when Central is not up or the connection drops (a closed connection counts as a failure);</li>
 *   <li>exponential backoff 3 s, 6 s, 12 s: 3 retries;</li>
 *   <li>after the 3rd failed retry: log an error and stop;</li>
 *   <li>a successful connect resets the count, so the next drop gets 3 fresh retries;</li>
 *   <li>values are hard-coded on purpose (test client only).</li>
 * </ul>
 */
public class FeedClient {

    private static final Logger log = LoggerFactory.getLogger(FeedClient.class);

    static final int MAX_RETRIES = 3;
    static final Duration FIRST_BACKOFF = Duration.ofSeconds(3);

    /** Signals that drive the retry: CONNECTED resets the retry count (transient errors). */
    private enum Event { CONNECTED, MESSAGE }

    private final URI url;
    private final int maxRetries;
    private final Duration firstBackoff;
    private final Consumer<String> onMessage;

    public FeedClient(URI url) {
        this(url, MAX_RETRIES, FIRST_BACKOFF, text -> log.info("Received: {}", text));
    }

    /** For tests: shorter backoff and a message hook. */
    FeedClient(URI url, int maxRetries, Duration firstBackoff, Consumer<String> onMessage) {
        this.url = url;
        this.maxRetries = maxRetries;
        this.firstBackoff = firstBackoff;
        this.onMessage = onMessage;
    }

    /** Runs until the retries are exhausted. Completes after logging the final error. */
    public Mono<Void> run() {
        return Flux.defer(this::connectOnce)
                .retryWhen(Retry.backoff(maxRetries, firstBackoff)
                        .jitter(0)              // exact 3 s, 6 s, 12 s
                        .transientErrors(true)  // a successful connect starts a fresh set of retries
                        .doBeforeRetry(s -> log.warn("Connection to {} failed ({}); retry {}/{} in {}",
                                url, s.failure().getMessage(), s.totalRetriesInARow() + 1, maxRetries,
                                firstBackoff.multipliedBy(1L << s.totalRetriesInARow()))))
                .onErrorResume(error -> {
                    log.error("Giving up on {} after {} retries: {}", url, maxRetries, error.getMessage());
                    return Flux.empty();
                })
                .then();
    }

    private Flux<Event> connectOnce() {
        Flux<Event> session = HttpClient.create()
                .websocket()
                .uri(url)
                .handle((in, out) -> Flux.concat(
                        Mono.fromCallable(() -> {
                            log.info("Connected to {}", url);
                            return Event.CONNECTED;
                        }),
                        in.receive().asString().map(text -> {
                            onMessage.accept(text);
                            return Event.MESSAGE;
                        })));
        // A closed connection is treated as a failure, so it triggers a reconnect.
        return session.concatWith(Flux.error(new IllegalStateException("connection closed")));
    }
}
