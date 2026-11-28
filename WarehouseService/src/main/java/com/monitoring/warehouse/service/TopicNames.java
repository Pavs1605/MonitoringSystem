package com.monitoring.warehouse.service;

import java.util.Locale;

import com.monitoring.warehouse.config.WarehouseProperties;
import org.springframework.stereotype.Component;

/** Topic per sensor type: readings_sensor_&lt;type&gt;_topic; DLQ: the same name + "_dlq". */
@Component
public class TopicNames {

    private final String pattern;
    private final String dlqSuffix;

    public TopicNames(WarehouseProperties properties) {
        this.pattern = properties.kafka().topicPattern();
        this.dlqSuffix = properties.kafka().dlqSuffix();
    }

    public String topic(String sensorType) {
        return String.format(pattern, sensorType.toLowerCase(Locale.ROOT));
    }

    public String dlq(String sensorType) {
        return topic(sensorType) + dlqSuffix;
    }
}
