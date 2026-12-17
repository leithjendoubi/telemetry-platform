package com.telemetry.alerting.domain;

/** A command with invalid input (HTTP 400). */
public class InvalidCommandException extends RuntimeException {
    public InvalidCommandException(String message) {
        super(message);
    }
}
