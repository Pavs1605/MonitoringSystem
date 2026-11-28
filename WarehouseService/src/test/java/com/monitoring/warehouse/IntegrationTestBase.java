package com.monitoring.warehouse;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/** D26/D37: full Spring context on H2 with the real Liquibase schema; Kafka is mocked. */
@SpringBootTest
@ActiveProfiles("test")
public abstract class IntegrationTestBase {

    @Autowired
    protected JdbcTemplate jdbc;

    @MockitoBean
    protected KafkaTemplate<String, String> kafkaTemplate;

    @BeforeEach
    void cleanTables() {
        jdbc.update("delete from outbox");
        jdbc.update("delete from readings");
    }

    protected int count(String table) {
        return jdbc.queryForObject("select count(*) from " + table, Integer.class);
    }
}
