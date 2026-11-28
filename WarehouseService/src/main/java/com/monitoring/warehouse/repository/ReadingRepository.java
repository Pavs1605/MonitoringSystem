package com.monitoring.warehouse.repository;

import java.util.UUID;

import com.monitoring.warehouse.entity.Reading;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ReadingRepository extends JpaRepository<Reading, UUID> {
}
