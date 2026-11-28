package com.monitoring.warehouse.config;

import java.util.Collection;
import java.util.stream.Stream;

import com.monitoring.warehouse.service.SensorCache;
import com.monitoring.warehouse.service.TopicNames;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Topics are created by the warehouse with KafkaAdmin: one topic and one DLQ per sensor type
 * found in the sensor table at startup. A new sensor type needs config changes and a restart anyway.
 */
@Configuration
public class KafkaTopics {

    private final TopicNames topicNames;
    private final WarehouseProperties.Kafka kafka;

    public KafkaTopics(TopicNames topicNames, WarehouseProperties properties) {
        this.topicNames = topicNames;
        this.kafka = properties.kafka();
    }

    /** Created by KafkaAdmin on startup. */
    @Bean
    public KafkaAdmin.NewTopics readingTopics(SensorCache sensorCache) {
        return new KafkaAdmin.NewTopics(topicsFor(sensorCache.sensorTypes()));
    }

    private NewTopic[] topicsFor(Collection<String> sensorTypes) {
        return sensorTypes.stream()
                .flatMap(type -> Stream.of(topicNames.topic(type), topicNames.dlq(type)))
                .map(name -> TopicBuilder.name(name).partitions(kafka.partitions()).replicas(kafka.replicas()).build())
                .toArray(NewTopic[]::new);
    }
}
