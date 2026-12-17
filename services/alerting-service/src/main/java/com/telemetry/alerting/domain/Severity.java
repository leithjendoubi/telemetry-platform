package com.telemetry.alerting.domain;

import java.time.Duration;
import java.time.Instant;

/** Spec 7.3: CRITICAL if the peak probability is at least 0.95 and the episode lasts at least 3 minutes. */
public enum Severity {
    WARNING,
    CRITICAL;

    public static final double CRITICAL_PEAK = 0.95;
    public static final Duration CRITICAL_DURATION = Duration.ofMinutes(3);

    public static Severity of(double peakProbability, Instant openedAt, Instant lastEventTime) {
        boolean longEnough = Duration.between(openedAt, lastEventTime).compareTo(CRITICAL_DURATION) >= 0;
        return peakProbability >= CRITICAL_PEAK && longEnough ? CRITICAL : WARNING;
    }
}
