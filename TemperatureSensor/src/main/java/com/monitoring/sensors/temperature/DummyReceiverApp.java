package com.monitoring.sensors.temperature;

import com.monitoring.sensors.temperature.config.AppConfig;
import com.monitoring.sensors.temperature.udp.SensorSender;
import io.netty.channel.socket.DatagramPacket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.netty.Connection;
import reactor.netty.udp.UdpServer;

import java.nio.charset.StandardCharsets;

/**
 * Test-only dummy UDP receiver (D29): its own main class, listens on its own configurable port
 * ({@code dummy.receiver.port}) and just logs every packet it receives. It is not the real
 * Warehouse Service receiver, which is designed separately.
 */
public class DummyReceiverApp {

    private static final Logger log = LoggerFactory.getLogger(DummyReceiverApp.class);

    public static void main(String[] args) {
        int port = AppConfig.loadFromClasspath().dummyReceiverPort();
        Connection server = start(port);
        log.info("Dummy receiver listening on {}:{}", SensorSender.HOST, port);
        server.onDispose().block();
    }

    /** Binds the receiver and logs every packet it receives (port 0 = any free port, used by the test). */
    static Connection start(int port) {
        return UdpServer.create()
                .host(SensorSender.HOST)
                .port(port)
                .handle((inbound, outbound) -> inbound.receiveObject()
                        .cast(DatagramPacket.class)
                        .doOnNext(packet -> log.info("Received from {}: [{}]",
                                packet.sender(), packet.content().toString(StandardCharsets.UTF_8)))
                        .then())
                .bindNow();
    }
}
