package com.telemetry.alerting.domain;

import java.time.Instant;

/**
 * One entry of an alert's append-only timeline (FR-ALR-02): a domain event of spec 7.3 with its audit data. The
 * persistence adapter stores it, gives it its timeline id, and writes alert.state-changed.v1 to the outbox.
 */
public record AlertChange(
        AlertEventType eventType,
        AlertState fromState,
        AlertState toState,
        Severity severity,
        Actor actor,
        String reason,
        Instant at) {}
