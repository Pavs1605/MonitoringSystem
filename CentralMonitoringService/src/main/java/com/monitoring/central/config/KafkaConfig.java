package com.monitoring.central.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Configuration
public class KafkaConfig {

    /**
     * D31: an exception thrown while processing a record is retried max-retries (3) times with a fixed
     * backoff (3 s). After the last retry the record is logged and skipped, and its offset is committed.
     * D18: a record that could not be deserialized (DeserializationException) is never retried; it is
     * logged and skipped straight away (DefaultErrorHandler treats it as not retryable).
     * Spring Boot plugs this bean into the @KafkaListener container factory.
     */
    @Bean
    public CommonErrorHandler kafkaErrorHandler(CentralProperties properties) {
        CentralProperties.Retry retry = properties.kafka().retry();
        DefaultErrorHandler handler = new DefaultErrorHandler(
                (record, error) -> log.error("Skipping record from {}-{}@{} after {} retries: {}",
                        record.topic(), record.partition(), record.offset(), retry.maxRetries(),
                        error.getMessage(), error),
                new FixedBackOff(retry.backoff().toMillis(), retry.maxRetries()));
        handler.setCommitRecovered(true);
        return handler;
    }
}
