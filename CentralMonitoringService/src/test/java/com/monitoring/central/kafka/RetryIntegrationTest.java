package com.monitoring.central.kafka;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import com.monitoring.central.dto.ReadingMessage;
import com.monitoring.central.service.ReadingProcessor;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** D31: a temporary exception is retried 3 times (fixed backoff), then the record is logged and skipped. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"readings_sensor_temperature_topic", "readings_sensor_humidity_topic"})
class RetryIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker broker;
    @MockitoBean
    private ReadingProcessor processor;

    @Test
    void failingRecordIsTriedFourTimesThenSkipped() throws Exception {
        doThrow(new IllegalStateException("temporary failure")).doThrow(new IllegalStateException("temporary failure"))
                .doThrow(new IllegalStateException("temporary failure")).doThrow(new IllegalStateException("temporary failure"))
                .doNothing().when(processor).process(any(ReadingMessage.class));
        KafkaTemplate<String, String> producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)));

        producer.send("readings_sensor_temperature_topic", "w1:t1", json("t1")).get();
        // 1 attempt + 3 retries, then skipped
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> verify(processor, times(4)).process(any()));

        producer.send("readings_sensor_temperature_topic", "w1:t2", json("t2")).get();
        // the next record is processed: the failing one did not block the partition
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> verify(processor, atLeast(5)).process(any()));
    }

    private static String json(String sensorId) {
        return """
                {"readingId":"%s","warehouseId":"w1","sensorId":"%s","sensorType":"TEMPERATURE",\
                "value":"30","unit":"CELSIUS","receivedAt":"%s"}""".formatted(UUID.randomUUID(), sensorId, Instant.now());
    }
}
