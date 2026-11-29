package com.monitoring.warehouse.udp;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.UUID;

import com.monitoring.warehouse.config.WarehouseProperties;
import com.monitoring.warehouse.service.PacketParser;
import com.monitoring.warehouse.service.PacketValidator;
import com.monitoring.warehouse.service.ReadingService;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

/** D24/D25: a failed save or an invalid packet is dropped per packet; the stream keeps going. */
class PacketHandlerTest {

    @Test
    void saveFailureDoesNotTerminateTheStream() {
        ReadingService readingService = mock(ReadingService.class);
        when(readingService.save(any()))
                .thenThrow(new IllegalStateException("database down"))
                .thenReturn(UUID.randomUUID());
        WarehouseProperties properties = new WarehouseProperties(
                "w1", new WarehouseProperties.Udp("127.0.0.1", List.of(), 100), null, null);
        PacketHandler handler = new PacketHandler(new PacketValidator(new PacketParser()),
                readingService, Schedulers.boundedElastic(), properties);

        handler.handle(Flux.just(
                "sensor_id=t1; value=30",   // save throws
                "garbage",                  // invalid
                "sensor_id=t1; value=31"),  // saved
                new WarehouseProperties.Listener("TEMPERATURE", 3344, "CELSIUS")).blockLast();

        // the stream completed normally and the third packet was still processed
        verify(readingService, times(2)).save(any());
    }
}
