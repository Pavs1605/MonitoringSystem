package com.monitoring.central;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.client.ReactorNettyWebSocketClient;
import reactor.core.Disposable;

/**
 * D37: end to end on embedded Kafka. A JSON record on a warehouse topic reaches a real WebSocket client
 * as READING or ALARM (D1-D3, D7, D22); bad JSON is skipped (D18); offsets are committed (D14, D20).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"readings_sensor_temperature_topic", "readings_sensor_humidity_topic"})
class CentralIntegrationTest {

    private static final String TEMPERATURE_TOPIC = "readings_sensor_temperature_topic";

    @LocalServerPort
    private int port;
    @Autowired
    private EmbeddedKafkaBroker broker;
    @Autowired
    private ObjectMapper objectMapper;

    private KafkaTemplate<String, String> producer;
    private final List<String> received = new CopyOnWriteArrayList<>();
    private Disposable client;

    @BeforeEach
    void connectClient() {
        producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)));
        client = new ReactorNettyWebSocketClient()
                .execute(URI.create("ws://localhost:" + port + "/ws/readings"),
                        session -> session.receive().map(WebSocketMessage::getPayloadAsText)
                                .doOnNext(received::add).then())
                .subscribe();
        // the feed is best effort (D4): wait until the client is subscribed before sending
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            producer.send(TEMPERATURE_TOPIC, "w1:t9", json("w1", "t9", "1", "CELSIUS")).get();
            return !received.isEmpty();
        });
        received.clear();
    }

    @AfterEach
    void disconnect() {
        client.dispose();
    }

    @Test
    void readingAboveThresholdReachesTheClientAsReadingThenAlarm() throws Exception { // D7
        producer.send(TEMPERATURE_TOPIC, "w1:t1", json("w1", "t1", "36", "CELSIUS")).get();

        assertThat(awaitMessageFor("t1", "READING").has("threshold")).isFalse();
        JsonNode message = awaitMessageFor("t1", "ALARM");
        assertThat(message.get("messageType").asText()).isEqualTo("ALARM");
        assertThat(message.get("warehouseId").asText()).isEqualTo("w1");
        assertThat(message.get("value").asText()).isEqualTo("36");
        assertThat(message.get("threshold").decimalValue()).isEqualByComparingTo("35");
        assertThat(message.get("thresholdUnit").asText()).isEqualTo("CELSIUS");
    }

    @Test
    void humidityBelowThresholdReachesTheClientAsReading() throws Exception {
        producer.send("readings_sensor_humidity_topic", "w1:h1", json("w1", "h1", "40", "PERCENT")).get();

        JsonNode message = awaitMessageFor("h1");
        assertThat(message.get("messageType").asText()).isEqualTo("READING");
        assertThat(message.has("threshold")).isFalse();
    }

    @Test
    void badJsonIsSkippedAndTheNextRecordIsStillProcessed() throws Exception {
        producer.send(TEMPERATURE_TOPIC, "w1:t2", "{not json").get();
        producer.send(TEMPERATURE_TOPIC, "w1:t2", json("w1", "t2", "20", "CELSIUS")).get();

        assertThat(awaitMessageFor("t2").get("value").asText()).isEqualTo("20");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(committedOffset(TEMPERATURE_TOPIC)).isEqualTo(endOffset(TEMPERATURE_TOPIC)));
    }

    private JsonNode awaitMessageFor(String sensorId, String messageType) throws Exception {
        String type = "\"messageType\":\"" + messageType + "\"";
        await().atMost(Duration.ofSeconds(10)).until(() -> received.stream()
                .anyMatch(m -> m.contains("\"" + sensorId + "\"") && m.contains(type)));
        String text = received.stream().filter(m -> m.contains("\"" + sensorId + "\"") && m.contains(type))
                .findFirst().orElseThrow();
        return objectMapper.readTree(text);
    }

    private JsonNode awaitMessageFor(String sensorId) throws Exception {
        await().atMost(Duration.ofSeconds(10)).until(() -> received.stream().anyMatch(m -> m.contains("\"" + sensorId + "\"")));
        String text = received.stream().filter(m -> m.contains("\"" + sensorId + "\"")).findFirst().orElseThrow();
        return objectMapper.readTree(text);
    }

    private long committedOffset(String topic) throws Exception {
        try (AdminClient admin = admin()) {
            OffsetAndMetadata offset = admin.listConsumerGroupOffsets("central-monitoring-service")
                    .partitionsToOffsetAndMetadata().get().get(new TopicPartition(topic, 0));
            return offset == null ? -1 : offset.offset();
        }
    }

    private long endOffset(String topic) throws Exception {
        try (AdminClient admin = admin()) {
            return admin.listOffsets(Map.of(new TopicPartition(topic, 0),
                            org.apache.kafka.clients.admin.OffsetSpec.latest()))
                    .partitionResult(new TopicPartition(topic, 0)).get().offset();
        }
    }

    private AdminClient admin() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()));
    }

    private static String json(String warehouseId, String sensorId, String value, String unit) {
        String type = "PERCENT".equals(unit) ? "HUMIDITY" : "TEMPERATURE";
        return """
                {"readingId":"%s","warehouseId":"%s","sensorId":"%s","sensorType":"%s",\
                "value":"%s","unit":"%s","receivedAt":"%s"}"""
                .formatted(UUID.randomUUID(), warehouseId, sensorId, type, value, unit, Instant.now());
    }
}
