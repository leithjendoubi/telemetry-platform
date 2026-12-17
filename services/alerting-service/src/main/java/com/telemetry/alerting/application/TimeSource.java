package com.telemetry.alerting.application;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * The service clock, cut to milliseconds: PostgreSQL keeps microseconds and the contracts show milliseconds, so the
 * same instant is stored, published and compared everywhere. Tests replace the clock.
 */
public class TimeSource {

    private final Clock clock;

    public TimeSource(Clock clock) {
        this.clock = clock;
    }

    public Instant now() {
        return clock.instant().truncatedTo(ChronoUnit.MILLIS);
    }
}
