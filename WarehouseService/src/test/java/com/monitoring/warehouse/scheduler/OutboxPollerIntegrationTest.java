package com.monitoring.warehouse.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.monitoring.warehouse.IntegrationTestBase;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.service.ReadingService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.SendResult;

/** Kafka step: parallel send, sent status, 3 retries then failed + DLQ, stuck-row reset. */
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
        UUID readingId = readingService.save(new ValidPacket("t1", "31", receivedAt));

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
    void unitInTheMessageComesFromTheSensorTableAtSendTime() throws Exception {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        jdbc.update("update sensor set unit = 'FAHRENHEIT' where sensor_id = 't2'");
        try {
            readingService.save(new ValidPacket("t2", "100", Instant.now()));

            poller.poll();

            ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
            verify(kafkaTemplate).send(eq(TOPIC), eq("w1:t2"), json.capture());
            assertThat(objectMapper.readTree(json.getValue()).get("unit").asText()).isEqualTo("FAHRENHEIT");
        } finally {
            jdbc.update("update sensor set unit = 'CELSIUS' where sensor_id = 't2'");
        }
    }

    @Test
    void sendsABatchInParallel() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        for (int i = 0; i < 5; i++) {
            readingService.save(new ValidPacket("t1", String.valueOf(30 + i), Instant.now()));
        }

        poller.poll();

        verify(kafkaTemplate, times(5)).send(eq(TOPIC), eq("w1:t1"), anyString());
        assertThat(jdbc.queryForObject("select count(*) from outbox where status = 'sent'", Integer.class))
                .isEqualTo(5);
    }

    @Test
    void retriesThreeTimesThenMarksFailedAndSendsToDlq() {
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(new RuntimeException("broker down")));
        when(kafkaTemplate.send(eq(DLQ), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "40", Instant.now()));

        poller.poll();

        verify(kafkaTemplate, times(4)).send(eq(TOPIC), eq("w1:t1"), anyString()); // 1 attempt + 3 retries
        verify(kafkaTemplate).send(eq(DLQ), eq("w1:t1"), anyString());
        assertThat(statusOf(readingId)).isEqualTo("failed");
        assertThat(jdbc.queryForObject("select retry_count from outbox where reading_id = ?", Integer.class, readingId))
                .isEqualTo(3);
    }

    @Test
    void succeedsOnARetryWithoutUsingTheDlq() {
        when(kafkaTemplate.send(eq(TOPIC), anyString(), anyString()))
                .thenAnswer(inv -> CompletableFuture.failedFuture(new RuntimeException("blip")))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "33", Instant.now()));

        poller.poll();

        verify(kafkaTemplate, never()).send(eq(DLQ), anyString(), anyString());
        assertThat(statusOf(readingId)).isEqualTo("sent");
        assertThat(jdbc.queryForObject("select retry_count from outbox where reading_id = ?", Integer.class, readingId))
                .isEqualTo(1);
    }

    @Test
    void stuckInProgressRowIsResetAndPublished() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, null)));
        UUID readingId = readingService.save(new ValidPacket("t1", "31", Instant.now()));
        // Simulate a crash mid-send 20 s ago (stuck timeout is 10 s)
        jdbc.update("update outbox set status = 'in_progress', last_updated_at = ? where reading_id = ?",
                Timestamp.from(Instant.now().minusSeconds(20)), readingId);

        poller.poll();

        assertThat(statusOf(readingId)).isEqualTo("sent");
    }

    @Test
    void recentInProgressRowIsLeftAlone() {
        UUID readingId = readingService.save(new ValidPacket("t1", "31", Instant.now()));
        jdbc.update("update outbox set status = 'in_progress', last_updated_at = ? where reading_id = ?",
                Timestamp.from(Instant.now()), readingId);

        poller.poll();

        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());
        assertThat(statusOf(readingId)).isEqualTo("in_progress");
    }

    private String statusOf(UUID readingId) {
        return jdbc.queryForObject("select status from outbox where reading_id = ?", String.class, readingId);
    }
}
