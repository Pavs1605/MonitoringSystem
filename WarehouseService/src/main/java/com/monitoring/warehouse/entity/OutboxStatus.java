package com.monitoring.warehouse.entity;

/** D20: outbox row states. Stored in lower case (pending, in_progress, sent, failed). */
public enum OutboxStatus {
    PENDING,
    IN_PROGRESS,
    SENT,
    FAILED;

    public String dbValue() {
        return name().toLowerCase();
    }
}
