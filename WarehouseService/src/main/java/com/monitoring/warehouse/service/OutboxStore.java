package com.monitoring.warehouse.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.monitoring.warehouse.dto.OutboxMessage;
import com.monitoring.warehouse.entity.OutboxStatus;
import com.monitoring.warehouse.repository.OutboxRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Transactional outbox state changes used by the poller. */
@Component
public class OutboxStore {

    private final OutboxRepository repository;

    public OutboxStore(OutboxRepository repository) {
        this.repository = repository;
    }

    /** Stuck rows (e.g. after a crash) go back to pending once they are older than the timeout. */
    @Transactional
    public int resetStuck(Duration stuckTimeout) {
        Instant now = Instant.now();
        return repository.resetStuck(OutboxStatus.IN_PROGRESS, OutboxStatus.PENDING, now.minus(stuckTimeout), now);
    }

    /**
     * Claims up to batchSize pending rows that are due (next_attempt_at reached, oldest first) by setting them
     * in_progress, and returns their messages.
     */
    @Transactional
    public List<OutboxMessage> claimBatch(int batchSize) {
        List<UUID> ids = repository.findDueIds(OutboxStatus.PENDING, Instant.now(), PageRequest.of(0, batchSize));
        if (ids.isEmpty()) {
            return List.of();
        }
        repository.updateStatus(ids, OutboxStatus.IN_PROGRESS, Instant.now());
        return repository.findMessages(ids);
    }

    @Transactional
    public void markSent(UUID outboxId) {
        repository.updateStatus(List.of(outboxId), OutboxStatus.SENT, Instant.now());
    }

    @Transactional
    public void markFailed(UUID outboxId) {
        repository.updateStatus(List.of(outboxId), OutboxStatus.FAILED, Instant.now());
    }

    /** Review F2: back to pending, retry_count + 1, claimable again after the backoff. */
    @Transactional
    public void scheduleRetry(UUID outboxId, Duration backoff) {
        Instant now = Instant.now();
        repository.scheduleRetry(outboxId, OutboxStatus.PENDING, now.plus(backoff), now);
    }
}
