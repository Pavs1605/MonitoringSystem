package com.monitoring.central.kafka;

import com.monitoring.central.dto.ReadingMessage;
import com.monitoring.central.service.ReadingProcessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * D1/D12/D13: plain Spring Kafka listener on the exact topic names from central.kafka.topics.
 * D20: AckMode.RECORD commits the offset after this method returns (after check, log and push, D14).
 * D21: one listener thread handles each partition's records one by one, so order is kept.
 * D23: runs on a virtual thread (spring.threads.virtual.enabled=true).
 */
@Component
public class ReadingListener {

    private final ReadingProcessor processor;

    public ReadingListener(ReadingProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(topics = "#{'${central.kafka.topics}'.split(',')}")
    public void onReading(ReadingMessage reading) {
        processor.process(reading);
    }
}
