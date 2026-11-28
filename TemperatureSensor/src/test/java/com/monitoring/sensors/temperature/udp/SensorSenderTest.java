package com.monitoring.sensors.temperature.udp;

import com.monitoring.sensors.temperature.config.SensorConfig;
import com.monitoring.sensors.temperature.simulation.FailureInjector;
import com.monitoring.sensors.temperature.simulation.ValueGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/** Sends real datagrams to a plain JDK socket on a free localhost port. */
class SensorSenderTest {

    private DatagramSocket socket;

    @BeforeEach
    void openSocket() throws Exception {
        socket = new DatagramSocket(0, InetAddress.getByName(SensorSender.HOST));
        socket.setSoTimeout(3_000);
    }

    @AfterEach
    void closeSocket() {
        socket.close();
    }

    private SensorSender sender(double failureRate) {
        SensorConfig config = new SensorConfig("t1", socket.getLocalPort(), 50, 30, 3, 0, 60, 35, failureRate, 0.7);
        return new SensorSender(config,
                new ValueGenerator(config, new Random(1)),
                new FailureInjector(failureRate, new Random(1)),
                Clock.systemDefaultZone());
    }

    @Test
    void sendsPayloadsInTheBriefSyntax() throws Exception {
        List<SendResult> results = sender(0.0).start().take(3).collectList().block(Duration.ofSeconds(5));

        assertThat(results).hasSize(3).allMatch(SendResult::sent);

        DatagramPacket packet = new DatagramPacket(new byte[256], 256);
        socket.receive(packet);
        String payload = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
        assertThat(payload).isEqualTo("sensor_id=t1; value=30");
    }

    @Test
    void failedSendsAreReportedAndTheStreamKeepsGoing() {
        // failureRate 1.0: every send fails, yet every tick still produces a result (D18, D32)
        List<SendResult> results = sender(1.0).start().take(5).collectList().block(Duration.ofSeconds(5));

        assertThat(results).hasSize(5).noneMatch(SendResult::sent);
        assertThat(results).extracting(SendResult::tick).containsExactly(0L, 1L, 2L, 3L, 4L);
    }
}
