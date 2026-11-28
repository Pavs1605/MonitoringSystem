package com.monitoring.warehouse.exception;

/** A packet failed parsing or validation (D8, D9). It is dropped and logged at WARN (D11). */
public class InvalidPacketException extends RuntimeException {

    public InvalidPacketException(String reason) {
        super(reason);
    }
}
