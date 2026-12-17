package com.telemetry.alerting.domain;

/** States of the alert state machine (spec 7.5, Figure 4). FALSE_POSITIVE and RESOLVED are final. */
public enum AlertState {
    OPEN,
    ACKNOWLEDGED,
    RESOLVED,
    FALSE_POSITIVE,
    SUPPRESSED;

    public boolean isFinal() {
        return this == RESOLVED || this == FALSE_POSITIVE;
    }
}
