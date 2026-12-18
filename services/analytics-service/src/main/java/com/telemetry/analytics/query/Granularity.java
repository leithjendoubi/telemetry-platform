package com.telemetry.analytics.query;

import com.fasterxml.jackson.annotation.JsonValue;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Resolution of a series (FR-ANA-03): raw samples (15 s) or one of the continuous aggregates of spec 8.4. The
 * order of the constants is from finest to coarsest; automatic selection walks it in that order.
 */
public enum Granularity {
    RAW("raw", Duration.ofSeconds(15)),
    MINUTE("1m", Duration.ofMinutes(1)),
    FIVE_MINUTES("5m", Duration.ofMinutes(5)),
    HOUR("1h", Duration.ofHours(1));

    private final String label;
    private final Duration step;

    Granularity(String label, Duration step) {
        this.label = label;
        this.step = step;
    }

    @JsonValue
    public String label() {
        return label;
    }

    public Duration step() {
        return step;
    }

    /** PostgreSQL interval literal of the step, for time_bucket. Only these constant strings reach SQL. */
    String interval() {
        return step.toSeconds() + " seconds";
    }

    /** "auto" gives an empty Optional; an unknown label is an IllegalArgumentException. */
    public static Optional<Granularity> parse(String label) {
        if ("auto".equals(label)) {
            return Optional.empty();
        }
        for (Granularity g : values()) {
            if (g.label.equals(label)) {
                return Optional.of(g);
            }
        }
        throw new IllegalArgumentException("unknown granularity '" + label + "'");
    }

    /**
     * Number of points in [from, to): aligned buckets for the aggregates (a bucket that starts before {@code from}
     * counts), one per 15-second sample for raw.
     */
    public long points(Instant from, Instant to) {
        long stepMs = step.toMillis();
        if (this == RAW) {
            return Math.ceilDiv(to.toEpochMilli() - from.toEpochMilli(), stepMs);
        }
        return Math.floorDiv(to.toEpochMilli() - 1, stepMs) - Math.floorDiv(from.toEpochMilli(), stepMs) + 1;
    }

    /** The finest of {@code allowed} (finest first) whose point count fits {@code maxPoints}; empty if none does. */
    public static Optional<Granularity> auto(Instant from, Instant to, int maxPoints, List<Granularity> allowed) {
        return allowed.stream().filter(g -> g.points(from, to) <= maxPoints).findFirst();
    }
}
