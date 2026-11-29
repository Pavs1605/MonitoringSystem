package com.monitoring.sensors.temperature;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import reactor.netty.Connection;

/** D29: the dummy receiver binds and accepts packets. */
class DummyReceiverAppTest {

    @Test
    void bindsAndReceivesAPacket() throws Exception {
        Connection server = DummyReceiverApp.start(0);
        try (DatagramSocket socket = new DatagramSocket()) {
            int port = ((InetSocketAddress) server.address()).getPort();
            assertThat(port).isPositive();
            byte[] payload = "sensor_id=t1; value=30".getBytes(StandardCharsets.UTF_8);
            socket.send(new DatagramPacket(payload, payload.length, InetAddress.getLoopbackAddress(), port));
            Thread.sleep(200); // the receiver only logs; give it time to handle the packet
            assertThat(server.isDisposed()).isFalse();
        } finally {
            server.disposeNow();
        }
    }
}
