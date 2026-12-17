package com.telemetry.alerting.domain;

import java.util.Objects;

/** What an alert is about (spec 7.3 value object). */
public record Subject(String serviceName, String instanceId) {
    public Subject {
        Objects.requireNonNull(serviceName, "serviceName");
        Objects.requireNonNull(instanceId, "instanceId");
    }
}
