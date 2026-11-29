package com.monitoring.warehouse.repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

import com.monitoring.warehouse.dto.OutboxMessage;
import com.monitoring.warehouse.entity.OutboxEntry;
import com.monitoring.warehouse.entity.OutboxStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface OutboxRepository extends JpaRepository<OutboxEntry, UUID> {

    /** Review F2: only rows that are due (next_attempt_at reached), oldest first. */
    @Query("select o.id from OutboxEntry o where o.status = :status and o.nextAttemptAt <= :now order by o.createdAt")
    List<UUID> findDueIds(OutboxStatus status, Instant now, Pageable page);

    @Modifying
    @Query("update OutboxEntry o set o.status = :status, o.lastUpdatedAt = :now where o.id in :ids")
    int updateStatus(Collection<UUID> ids, OutboxStatus status, Instant now);

    @Modifying
    @Query("update OutboxEntry o set o.status = :to, o.lastUpdatedAt = :now "
            + "where o.status = :from and o.lastUpdatedAt < :olderThan")
    int resetStuck(OutboxStatus from, OutboxStatus to, Instant olderThan, Instant now);

    /** Review F2: a retryable failure puts the row back to pending, due again at nextAttemptAt. */
    @Modifying
    @Query("update OutboxEntry o set o.status = :status, o.retryCount = o.retryCount + 1, "
            + "o.nextAttemptAt = :nextAttemptAt, o.lastUpdatedAt = :now where o.id = :id")
    int scheduleRetry(UUID id, OutboxStatus status, Instant nextAttemptAt, Instant now);

    /** D28: the message is built by joining outbox -> readings -> sensor through the reference ids. */
    @Query("select new com.monitoring.warehouse.dto.OutboxMessage("
            + "o.id, r.id, r.sensorId, s.sensorType, r.value, s.unit, r.receivedAt, o.retryCount, o.createdAt) "
            + "from OutboxEntry o "
            + "join Reading r on r.id = o.readingId "
            + "join Sensor s on s.sensorId = r.sensorId "
            + "where o.id in :ids")
    List<OutboxMessage> findMessages(Collection<UUID> ids);
}
