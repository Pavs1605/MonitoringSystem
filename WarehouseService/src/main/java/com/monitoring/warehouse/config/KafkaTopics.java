package com.monitoring.warehouse.config;

import java.util.Collection;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.monitoring.warehouse.service.TopicNames;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Topics are created by the warehouse with KafkaAdmin: one topic and one DLQ per sensor type
 * of the configured UDP listeners (D42). A new sensor type needs config changes and a restart anyway.
 */
@Configuration
public class KafkaTopics {

    private final TopicNames topicNames;
    private final WarehouseProperties properties;

    public KafkaTopics(TopicNames topicNames, WarehouseProperties properties) {
        this.topicNames = topicNames;
        this.properties = properties;
    }

    /** Created by KafkaAdmin on startup. */
    @Bean
    public KafkaAdmin.NewTopics readingTopics() {
        Set<String> sensorTypes = properties.udp().listeners().stream()
                .map(WarehouseProperties.Listener::sensorType)
                .collect(Collectors.toCollection(TreeSet::new));
        return new KafkaAdmin.NewTopics(topicsFor(sensorTypes));
    }

    private NewTopic[] topicsFor(Collection<String> sensorTypes) {
        return sensorTypes.stream()
                .flatMap(type -> Stream.of(topicNames.topic(type), topicNames.dlq(type)))
                .map(name -> TopicBuilder.name(name).partitions(properties.kafka().partitions())
                        .replicas(properties.kafka().replicas()).build())
                .toArray(NewTopic[]::new);
    }
}
