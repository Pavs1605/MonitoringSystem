package com.monitoring.warehouse.udp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import com.monitoring.warehouse.IntegrationTestBase;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** D26: UDP packet in -> reading + pending outbox row in the database, in one transaction. */
class UdpToDatabaseIntegrationTest extends IntegrationTestBase {

    @Autowired
    private UdpListeners listeners;

    @Test
    void validPacketIsStoredWithAPendingOutboxRow() throws Exception {
        send("TEMPERATURE", "sensor_id=t1; value=36.5");

        await().atMost(Duration.ofSeconds(5)).until(() -> count("outbox") == 1);

        Map<String, Object> reading = jdbc.queryForMap("select * from readings");
        assertThat(reading.get("SENSOR_ID")).isEqualTo("t1");
        assertThat(reading.get("VALUE")).isEqualTo("36.5");
        assertThat(reading.get("SENSOR_TYPE")).isEqualTo("TEMPERATURE"); // D42: from the listener
        assertThat(reading.get("UNIT")).isEqualTo("CELSIUS");
        assertThat(reading.get("RECEIVED_AT")).isNotNull();

        Map<String, Object> outbox = jdbc.queryForMap("select * from outbox");
        assertThat(outbox.get("READING_ID")).isEqualTo(reading.get("ID"));
        assertThat(outbox.get("STATUS")).isEqualTo("pending");
        assertThat(outbox.get("RETRY_COUNT")).isEqualTo(0);
    }

    @Test
    void invalidPacketsAreDroppedAndTheListenerKeepsWorking() throws Exception {
        send("TEMPERATURE", "garbage");                     // bad format
        send("TEMPERATURE", "sensor_id=t1; value=hot");     // text value
        send("TEMPERATURE", "sensor_id=t1;value=30");       // missing space
        send("TEMPERATURE", "sensor_id=t2; value=30");      // valid: proves the stream did not terminate

        await().atMost(Duration.ofSeconds(5)).until(() -> count("readings") == 1);
        Thread.sleep(300); // give any wrongly accepted packet time to show up
        assertThat(jdbc.queryForObject("select sensor_id from readings", String.class)).isEqualTo("t2");
        assertThat(count("outbox")).isEqualTo(1);
    }

    @Test
    void netcatLineEndingsAreAccepted() throws Exception { // D8: echo ... | nc -u adds \n (\r\n on Windows)
        send("TEMPERATURE", "sensor_id=t1; value=36\n");
        send("TEMPERATURE", "sensor_id=t2; value=37\r\n");

        await().atMost(Duration.ofSeconds(5)).until(() -> count("readings") == 2);
        assertThat(jdbc.queryForList("select value from readings order by value", String.class))
                .containsExactly("36", "37");
    }

    @Test
    void humidityListenerStoresHumidityReadings() throws Exception {
        send("HUMIDITY", "sensor_id=h2; value=55");

        await().atMost(Duration.ofSeconds(5)).until(() -> count("readings") == 1);
        Map<String, Object> reading = jdbc.queryForMap("select sensor_id, sensor_type, unit from readings");
        assertThat(reading.get("SENSOR_ID")).isEqualTo("h2");
        assertThat(reading.get("SENSOR_TYPE")).isEqualTo("HUMIDITY");
        assertThat(reading.get("UNIT")).isEqualTo("PERCENT");
    }

    private void send(String sensorType, String payload) throws Exception {
        InetSocketAddress address = (InetSocketAddress) listeners.connections().get(sensorType).address();
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.send(new DatagramPacket(bytes, bytes.length, address));
        }
    }
}
