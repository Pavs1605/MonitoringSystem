package com.monitoring.warehouse.entity;

/**
 * D20: outbox row states. Stored in lower case (pending, in_progress, sent, failed).
 * Review F2: a retryable failure keeps the row pending (with a later next_attempt_at); failed is only for
 * non-retryable errors or a row older than warehouse.outbox.give-up-after.
 */
public enum OutboxStatus {
    PENDING,
    IN_PROGRESS,
    SENT,
    FAILED;

    public String dbValue() {
        return name().toLowerCase();
    }
}
