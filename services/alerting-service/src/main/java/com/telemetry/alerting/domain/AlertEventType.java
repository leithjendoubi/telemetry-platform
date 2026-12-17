package com.telemetry.alerting.domain;

/** Domain events of the Alert aggregate (spec 7.3), the eventType of alert.state-changed.v1. */
public enum AlertEventType {
    AlertRaised,
    AlertSuppressed,
    AlertEpisodeUpdated,
    AlertAcknowledged,
    AlertMarkedFalsePositive,
    AlertConfirmed,
    AlertResolved
}
