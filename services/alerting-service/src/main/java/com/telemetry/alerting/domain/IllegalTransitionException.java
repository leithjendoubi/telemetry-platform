package com.telemetry.alerting.domain;

/** A command that the state machine of spec 7.5 does not allow in the alert's current state (HTTP 409). */
public class IllegalTransitionException extends RuntimeException {
    public IllegalTransitionException(String message) {
        super(message);
    }
}
