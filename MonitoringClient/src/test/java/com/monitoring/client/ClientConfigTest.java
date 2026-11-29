package com.monitoring.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Properties;

import org.junit.jupiter.api.Test;

class ClientConfigTest {

    @Test
    void readsTheUrl() {
        Properties p = new Properties();
        p.setProperty("central.ws.url", " ws://localhost:9000/ws/readings ");

        assertThat(ClientConfig.fromProperties(p).centralUrl().toString()).isEqualTo("ws://localhost:9000/ws/readings");
    }

    @Test
    void missingUrlFailsWithAClearMessage() {
        assertThatThrownBy(() -> ClientConfig.fromProperties(new Properties()))
                .hasMessageContaining("central.ws.url");
    }

    @Test
    void defaultFileOnTheClasspathIsValid() {
        assertThat(ClientConfig.loadFromClasspath().centralUrl().getPort()).isEqualTo(9000);
    }

    @Test
    void systemPropertyWinsOverEnvironmentAndFile() {
        Properties p = new Properties();
        p.setProperty("central.ws.url", "ws://localhost:9000/ws/readings");
        ClientConfig.applyOverride(p, "ws://central:9000/ws/readings", "ws://other:9000/ws/readings");
        assertThat(ClientConfig.fromProperties(p).centralUrl().getHost()).isEqualTo("central");
    }

    @Test
    void environmentOverridesTheFileAndBlankIsIgnored() {
        Properties p = new Properties();
        p.setProperty("central.ws.url", "ws://localhost:9000/ws/readings");
        ClientConfig.applyOverride(p, " ", "ws://central:9000/ws/readings");
        assertThat(ClientConfig.fromProperties(p).centralUrl().getHost()).isEqualTo("central");

        ClientConfig.applyOverride(p, null, "");
        assertThat(ClientConfig.fromProperties(p).centralUrl().getHost()).isEqualTo("central");
    }
}
