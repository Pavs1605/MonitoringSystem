package com.monitoring.warehouse.repository;

import com.monitoring.warehouse.entity.Sensor;
import org.springframework.data.jpa.repository.JpaRepository;

public interface SensorRepository extends JpaRepository<Sensor, String> {
}
