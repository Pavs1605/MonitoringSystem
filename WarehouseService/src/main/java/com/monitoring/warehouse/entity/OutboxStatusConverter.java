package com.monitoring.warehouse.entity;

import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

@Converter(autoApply = true)
public class OutboxStatusConverter implements AttributeConverter<OutboxStatus, String> {

    @Override
    public String convertToDatabaseColumn(OutboxStatus status) {
        return status == null ? null : status.dbValue();
    }

    @Override
    public OutboxStatus convertToEntityAttribute(String value) {
        return value == null ? null : OutboxStatus.valueOf(value.toUpperCase());
    }
}
