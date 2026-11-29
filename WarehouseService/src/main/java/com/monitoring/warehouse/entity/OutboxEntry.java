package com.monitoring.warehouse.entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * D28: one generic outbox table. It only references the reading (no payload copy);
 * the poller joins readings and sensor to build the Kafka message.
 */
@Entity
@Table(name = "outbox")
public class OutboxEntry {

    @Id
    @Column(name = "id")
    private UUID id;

    @Column(name = "reading_id", nullable = false)
    private UUID readingId;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "status", nullable = false)
    private OutboxStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "last_updated_at", nullable = false)
    private Instant lastUpdatedAt;

    /** Review F2: earliest time the poller may claim this row (now on insert, later after a retryable failure). */
    @Column(name = "next_attempt_at", nullable = false)
    private Instant nextAttemptAt;

    protected OutboxEntry() {
        // for JPA
    }

    private OutboxEntry(UUID id, UUID readingId, Instant now) {
        this.id = id;
        this.readingId = readingId;
        this.retryCount = 0;
        this.status = OutboxStatus.PENDING;
        this.createdAt = now;
        this.lastUpdatedAt = now;
        this.nextAttemptAt = now;
    }

    public static OutboxEntry pending(UUID id, UUID readingId, Instant now) {
        return new OutboxEntry(id, readingId, now);
    }

    public UUID getId() {
        return id;
    }

    public UUID getReadingId() {
        return readingId;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getLastUpdatedAt() {
        return lastUpdatedAt;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }
}
