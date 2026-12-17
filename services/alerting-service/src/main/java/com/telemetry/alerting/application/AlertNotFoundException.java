package com.telemetry.alerting.application;

/** No alert or rule with that id (HTTP 404). */
public class AlertNotFoundException extends RuntimeException {
    public AlertNotFoundException(String message) {
        super(message);
    }
}
