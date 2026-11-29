package com.monitoring.warehouse.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monitoring.warehouse.IntegrationTestBase;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.service.ReadingService;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.SendResult;

/** Kafka step: parallel send, sent status, retry with backoff until Kafka is back (review F2), failed + DLQ only
 * for non-retryable errors, give-up cap, stuck-row reset. */
class OutboxPollerIntegrationTest extends IntegrationTestBase {

    private static final String TOPIC = "readings_sensor_temperature_topic";
    private static final String DLQ = "readings_sensor_temperature_topic_dlq";

    @Autowired
    private OutboxPoller poller;
    @Autowired
    private ReadingService readingService;
    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void sendsReadingToItsTypeTopicAndMarksRowSent() throws Exception {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        Instant receivedAt = Instant.parse("2026-11-28T16:49:11.123Z");
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "31", "CELSIUS", receivedAt));

        poller.poll();

        ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq(TOPIC), eq("w1:t1"), json.capture());
        JsonNode message = objectMapper.readTree(json.getValue());
        assertThat(message.get("readingId").asText()).isEqualTo(readingId.toString());
        assertThat(message.get("warehouseId").asText()).isEqualTo("w1");
        assertThat(message.get("sensorId").asText()).isEqualTo("t1");
        assertThat(message.get("sensorType").asText()).isEqualTo("TEMPERATURE");
        assertThat(message.get("value").isTextual()).isTrue();
        assertThat(message.get("value").asText()).isEqualTo("31");
        assertThat(message.get("unit").asText()).isEqualTo("CELSIUS");
        assertThat(message.get("receivedAt").asText()).isEqualTo("2026-11-28T16:49:11.123Z");

        assertThat(statusOf(readingId)).isEqualTo("sent");
    }

    @Test
    void unitInTheMessageIsTheOneStoredWhenTheReadingWasReceived() throws Exception { // D42 (review N2)
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t2", "TEMPERATURE", "100", "FAHRENHEIT", Instant.now()));
        UUID other = readingService.save(new ValidPacket("t2", "TEMPERATURE", "36", "CELSIUS", Instant.now()));

        poller.poll();

        ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate, times(2)).send(eq(TOPIC), eq("w1:t2"), json.capture());
        assertThat(json.getAllValues()).extracting(v -> objectMapper.readTree(v).get("unit").asText())
                .containsExactlyInAnyOrder("FAHRENHEIT", "CELSIUS");
        assertThat(jdbc.queryForObject("select unit from readings where id = ?", String.class, readingId))
                .isEqualTo("FAHRENHEIT");
        assertThat(jdbc.queryForObject("select unit from readings where id = ?", String.class, other))
                .isEqualTo("CELSIUS");
    }

    @Test
    void sendsABatchInParallel() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        for (int i = 0; i < 5; i++) {
            readingService.save(new ValidPacket("t1", "TEMPERATURE", String.valueOf(30 + i), "CELSIUS", Instant.now()));
        }

        poller.poll();

        verify(kafkaTemplate, times(5)).send(eq(TOPIC), eq("w1:t1"), anyString());
        assertThat(jdbc.queryForObject("select count(*) from outbox where status = 'sent'", Integer.class))
                .isEqualTo(5);
    }

    @Test
    void brokerFailureKeepsRowPendingWithBackoffAndSendsItOnceKafkaIsBack() { // review F2
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(new RuntimeException("broker down")))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "40", "CELSIUS", Instant.now()));
        Instant before = Instant.now();

        poller.poll();

        assertThat(statusOf(readingId)).isEqualTo("pending");
        assertThat(retryCountOf(readingId)).isEqualTo(1);
        assertThat(nextAttemptAtOf(readingId)).isAfter(before.plusMillis(900)); // 1 s backoff
        verify(kafkaTemplate, never()).send(eq(DLQ), anyString(), anyString());

        poller.poll(); // not due yet: not sent again
        verify(kafkaTemplate, times(1)).send(eq(TOPIC), eq("w1:t1"), anyString());

        makeDue(readingId);
        poller.poll(); // Kafka is back
        verify(kafkaTemplate, times(2)).send(eq(TOPIC), eq("w1:t1"), anyString());
        assertThat(statusOf(readingId)).isEqualTo("sent");
    }

    @Test
    void longOutageNeverMarksTheRowFailed() { // review F2: retried until Kafka is back
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(new RuntimeException("broker down")));
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "40", "CELSIUS", Instant.now()));

        for (int i = 0; i < 10; i++) {
            makeDue(readingId);
            poller.poll();
        }

        assertThat(statusOf(readingId)).isEqualTo("pending");
        assertThat(retryCountOf(readingId)).isEqualTo(10);
        verify(kafkaTemplate, never()).send(eq(DLQ), anyString(), anyString());
    }

    @Test
    void nonRetryableErrorMarksFailedAndSendsToDlq() { // review F2
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(
                        new KafkaException("send failed", new RecordTooLargeException("too large"))));
        when(kafkaTemplate.send(eq(DLQ), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "40", "CELSIUS", Instant.now()));

        poller.poll();

        verify(kafkaTemplate, times(1)).send(eq(TOPIC), eq("w1:t1"), anyString());
        verify(kafkaTemplate).send(eq(DLQ), eq("w1:t1"), anyString());
        assertThat(statusOf(readingId)).isEqualTo("failed");
        assertThat(retryCountOf(readingId)).isZero();
    }

    @Test
    void rowOlderThanGiveUpAfterIsMarkedFailedWithoutDlq() { // review F2: 24 h cap
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(new RuntimeException("broker down")));
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "40", "CELSIUS", Instant.now()));
        jdbc.update("update outbox set created_at = ? where reading_id = ?",
                Timestamp.from(Instant.now().minus(Duration.ofHours(25))), readingId);

        poller.poll();

        assertThat(statusOf(readingId)).isEqualTo("failed");
        verify(kafkaTemplate, never()).send(eq(DLQ), anyString(), anyString());
    }

    @Test
    void backoffDoublesAndIsCapped() { // review F2
        Duration initial = Duration.ofSeconds(1);
        Duration max = Duration.ofSeconds(60);
        assertThat(OutboxPoller.backoff(0, initial, max)).isEqualTo(Duration.ofSeconds(1));
        assertThat(OutboxPoller.backoff(1, initial, max)).isEqualTo(Duration.ofSeconds(2));
        assertThat(OutboxPoller.backoff(2, initial, max)).isEqualTo(Duration.ofSeconds(4));
        assertThat(OutboxPoller.backoff(6, initial, max)).isEqualTo(Duration.ofSeconds(60)); // 64 s capped
        assertThat(OutboxPoller.backoff(1_000, initial, max)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void onlySerialisationAndTooLargeErrorsAreNotRetryable() {
        assertThat(OutboxPoller.isRetryable(new RuntimeException("timeout"))).isTrue();
        assertThat(OutboxPoller.isRetryable(new KafkaException("x", new SerializationException("bad")))).isFalse();
        assertThat(OutboxPoller.isRetryable(new RecordTooLargeException("big"))).isFalse();
    }

    @Test
    void stuckInProgressRowIsResetAndPublished() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "31", "CELSIUS", Instant.now()));
        // Simulate a crash mid-send 20 s ago (stuck timeout is 10 s)
        jdbc.update("update outbox set status = 'in_progress', last_updated_at = ? where reading_id = ?",
                Timestamp.from(Instant.now().minusSeconds(20)), readingId);

        poller.poll();

        assertThat(statusOf(readingId)).isEqualTo("sent");
    }

    @Test
    void recentInProgressRowIsLeftAlone() {
        UUID readingId = readingService.save(new ValidPacket("t1", "TEMPERATURE", "31", "CELSIUS", Instant.now()));
        jdbc.update("update outbox set status = 'in_progress', last_updated_at = ? where reading_id = ?",
                Timestamp.from(Instant.now()), readingId);

        poller.poll();

        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
        assertThat(statusOf(readingId)).isEqualTo("in_progress");
    }

    private int retryCountOf(UUID readingId) {
        return jdbc.queryForObject("select retry_count from outbox where reading_id = ?", Integer.class, readingId);
    }

    private Instant nextAttemptAtOf(UUID readingId) {
        return jdbc.queryForObject("select next_attempt_at from outbox where reading_id = ?", Timestamp.class, readingId)
                .toInstant();
    }

    private void makeDue(UUID readingId) {
        jdbc.update("update outbox set next_attempt_at = ? where reading_id = ?",
                Timestamp.from(Instant.now().minusSeconds(1)), readingId);
    }

    private String statusOf(UUID readingId) {
        return jdbc.queryForObject("select status from outbox where reading_id = ?", String.class, readingId);
    }
}
