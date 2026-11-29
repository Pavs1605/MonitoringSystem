package com.monitoring.warehouse.scheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monitoring.warehouse.config.WarehouseProperties;
import com.monitoring.warehouse.dto.OutboxMessage;
import com.monitoring.warehouse.service.OutboxStore;
import com.monitoring.warehouse.service.TopicNames;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * D19: scheduled poller that publishes outbox rows to Kafka (configurable interval).
 *
 * <p>Each poll:
 * <ol>
 *   <li>resets rows stuck in in_progress longer than the stuck timeout (10 s) back to pending;</li>
 *   <li>claims up to batch-size (200) pending rows that are due (next_attempt_at reached) by setting them in_progress;</li>
 *   <li>sends them to Kafka in parallel (one attempt each) and waits until every row has its own result;</li>
 *   <li>per row (review F2):
 *     <ul>
 *       <li>success: sent;</li>
 *       <li>non-retryable error (the message can never be sent: not serialisable, too large): failed + copy to the DLQ;</li>
 *       <li>any other error (broker down, timeout, network): back to pending, retry_count + 1, due again after an
 *           exponential backoff (1 s, 2 s, 4 s ... capped at 60 s), so nothing is lost while Kafka is down;</li>
 *       <li>a row older than give-up-after (24 h) that fails again: failed with an ERROR log, for a human to look at.</li>
 *     </ul>
 *   </li>
 * </ol>
 * Kafka callbacks run on the producer's I/O thread, so every follow-up step that touches the
 * database runs on the virtual-thread executor instead.
 */
@Slf4j
@Component
public class OutboxPoller {

    private final OutboxStore store;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TopicNames topicNames;
    private final ObjectMapper objectMapper;
    private final ExecutorService virtualThreadExecutor;
    private final WarehouseProperties.Outbox settings;
    private final String warehouseId;

    public OutboxPoller(OutboxStore store, KafkaTemplate<String, String> kafkaTemplate, TopicNames topicNames,
                        ObjectMapper objectMapper, ExecutorService virtualThreadExecutor,
                        WarehouseProperties properties) {
        this.store = store;
        this.kafkaTemplate = kafkaTemplate;
        this.topicNames = topicNames;
        this.objectMapper = objectMapper;
        this.virtualThreadExecutor = virtualThreadExecutor;
        this.settings = properties.outbox();
        this.warehouseId = properties.id();
    }

    @Scheduled(fixedDelayString = "${warehouse.outbox.poll-interval}")
    public void poll() {
        int reset = store.resetStuck(settings.stuckTimeout());
        if (reset > 0) {
            log.warn("Reset {} outbox rows stuck in in_progress back to pending", reset);
        }
        List<OutboxMessage> batch = store.claimBatch(settings.batchSize());
        if (batch.isEmpty()) {
            return;
        }
        // Parallel: start every send first, then wait for all of them.
        CompletableFuture.allOf(batch.stream().map(this::publish).toArray(CompletableFuture[]::new)).join();
        log.info("Processed batch of {} outbox rows", batch.size());
    }

    private CompletableFuture<Void> publish(OutboxMessage message) {
        String json;
        try {
            json = toJson(message);
        } catch (JsonProcessingException e) {
            log.error("Reading {} cannot be serialised; marking failed (not retryable)", message.readingId(), e);
            return CompletableFuture.runAsync(() -> store.markFailed(message.outboxId()), virtualThreadExecutor);
        }
        return send(topicNames.topic(message.sensorType()), key(message), json)
                .handleAsync((ok, error) -> {
                    if (error == null) {
                        store.markSent(message.outboxId());
                    } else {
                        onFailure(message, json, error);
                    }
                    return null;
                }, virtualThreadExecutor);
    }

    private void onFailure(OutboxMessage message, String json, Throwable error) {
        if (!isRetryable(error)) {
            log.error("Reading {} can never be sent ({}); marking failed and sending to DLQ",
                    message.readingId(), rootCause(error).toString(), error);
            store.markFailed(message.outboxId());
            sendToDlq(message, json);
            return;
        }
        if (settings.giveUpAfter() != null
                && message.createdAt().isBefore(Instant.now().minus(settings.giveUpAfter()))) {
            log.error("Giving up on reading {} after {} retries: still unsent {} after it was received; marking failed",
                    message.readingId(), message.retryCount(), settings.giveUpAfter(), error);
            store.markFailed(message.outboxId());
            return;
        }
        Duration backoff = backoff(message.retryCount(), settings.retryInitialBackoff(), settings.retryMaxBackoff());
        log.warn("Send of reading {} failed (retry {} in {}): {}",
                message.readingId(), message.retryCount() + 1, backoff, rootCause(error).getMessage());
        store.scheduleRetry(message.outboxId(), backoff);
    }

    /** Review F2: initial * 2^retriesDone, capped at max (1 s, 2 s, 4 s ... 60 s). */
    static Duration backoff(int retriesDone, Duration initial, Duration max) {
        if (retriesDone >= 30) {
            return max; // 2^30 already exceeds any sensible cap; avoids overflow
        }
        Duration next = initial.multipliedBy(1L << retriesDone);
        return next.compareTo(max) > 0 ? max : next;
    }

    /** Review F2: only errors that fail the same way every time skip the retry. Everything else is retried. */
    static boolean isRetryable(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof SerializationException || t instanceof RecordTooLargeException) {
                return false;
            }
        }
        return true;
    }

    private static Throwable rootCause(Throwable error) {
        Throwable t = error;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t;
    }

    private void sendToDlq(OutboxMessage message, String json) {
        String dlq = topicNames.dlq(message.sensorType());
        send(dlq, key(message), json).whenComplete((ok, error) -> {
            if (error != null) {
                // The row is already 'failed' in the database, so the reading is not lost.
                log.error("Could not send reading {} to DLQ {}", message.readingId(), dlq, error);
            }
        });
    }

    /** Central D39: key = "<warehouseId>:<sensorId>" (e.g. w1:t1), so each physical sensor has its own key. */
    private String key(OutboxMessage message) {
        return warehouseId + ":" + message.sensorId();
    }

    /** Wraps KafkaTemplate.send so a synchronous exception also becomes a failed future. */
    private CompletableFuture<Void> send(String topic, String key, String json) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(v -> kafkaTemplate.send(topic, key, json))
                .thenApply(result -> null);
    }

    private String toJson(OutboxMessage message) throws JsonProcessingException {
        return objectMapper.writeValueAsString(message.toReadingMessage(warehouseId));
    }
}
