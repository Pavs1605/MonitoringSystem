package com.monitoring.warehouse.service;

import java.time.Instant;
import java.util.UUID;

import com.fasterxml.uuid.impl.TimeBasedEpochGenerator;
import com.monitoring.warehouse.dto.ValidPacket;
import com.monitoring.warehouse.entity.OutboxEntry;
import com.monitoring.warehouse.entity.Reading;
import jakarta.persistence.EntityManager;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * D18: outbox pattern. The reading and its outbox row are inserted in ONE transaction;
 * there is no Kafka send here. Either both rows commit or neither does.
 * D24: no try/catch; an exception leaves this method, the transaction rolls back,
 * and the caller's onErrorResume drops the packet.
 */
@Service
public class ReadingService {

    private final EntityManager entityManager;
    private final TimeBasedEpochGenerator uuidV7Generator;

    public ReadingService(EntityManager entityManager, TimeBasedEpochGenerator uuidV7Generator) {
        this.entityManager = entityManager;
        this.uuidV7Generator = uuidV7Generator;
    }

    /** Stores the reading and a pending outbox row. Returns the reading id. */
    @Transactional
    public UUID save(ValidPacket packet) {
        UUID readingId = uuidV7Generator.generate();
        // persist (not merge): ids are assigned here, so there is no need to SELECT first
        entityManager.persist(new Reading(readingId, packet.sensorId(), packet.sensorType(), packet.value(), packet.unit(),
                packet.receivedAt()));
        entityManager.persist(OutboxEntry.pending(uuidV7Generator.generate(), readingId, Instant.now()));
        return readingId;
    }
}
