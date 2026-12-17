package com.telemetry.alerting.domain;

/** Operator overrides of spec 8.2: POST /alerts/{id}/override. */
public enum OverrideType {
    FALSE_POSITIVE,
    CONFIRMED
}
