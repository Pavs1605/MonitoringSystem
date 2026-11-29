package com.monitoring.warehouse.scheduler;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monitoring.warehouse.config.WarehouseProperties;
import com.monitoring.warehouse.dto.OutboxMessage;
import com.monitoring.warehouse.service.OutboxStore;
import com.monitoring.warehouse.service.TopicNames;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * D19: scheduled poller that publishes outbox rows to Kafka (configurable interval).
 *
 * <p>Each poll:
 * <ol>
 *   <li>resets rows stuck in in_progress longer than the stuck timeout (10 s) back to pending;</li>
 *   <li>claims up to batch-size (200) pending rows by setting them in_progress;</li>
 *   <li>sends them to Kafka in parallel and waits until every row has its own result;</li>
 *   <li>per row: success -> sent; failure -> up to 3 retries with a fixed 1 s backoff
 *       (retry_count incremented each time); still failing -> failed + copy to the DLQ topic.</li>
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
        log.info("Published batch of {} outbox rows", batch.size());
    }

    private CompletableFuture<Void> publish(OutboxMessage message) {
        String json = toJson(message);
        return sendWithRetry(message, json, 0)
                .handleAsync((ok, error) -> {
                    if (error == null) {
                        store.markSent(message.outboxId());
                    } else {
                        log.error("Giving up on reading {} after {} retries; marking failed and sending to DLQ",
                                message.readingId(), settings.maxRetries(), error);
                        store.markFailed(message.outboxId());
                        sendToDlq(message, json);
                    }
                    return null;
                }, virtualThreadExecutor);
    }

    private CompletableFuture<Void> sendWithRetry(OutboxMessage message, String json, int retriesDone) {
        return send(topicNames.topic(message.sensorType()), key(message), json)
                .exceptionallyComposeAsync(error -> {
                    if (retriesDone >= settings.maxRetries()) {
                        return CompletableFuture.failedFuture(error);
                    }
                    store.incrementRetry(message.outboxId());
                    log.warn("Send of reading {} failed (retry {}/{}): {}",
                            message.readingId(), retriesDone + 1, settings.maxRetries(), error.getMessage());
                    return sendWithRetry(message, json, retriesDone + 1);
                }, afterBackoff());
    }

    /** Fixed backoff: the retry is scheduled retry-backoff (1 s) later, on a virtual thread. */
    private Executor afterBackoff() {
        return CompletableFuture.delayedExecutor(
                settings.retryBackoff().toMillis(), TimeUnit.MILLISECONDS, virtualThreadExecutor);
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

    private String toJson(OutboxMessage message) {
        try {
            return objectMapper.writeValueAsString(message.toReadingMessage(warehouseId));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialise reading " + message.readingId(), e);
        }
    }
}
