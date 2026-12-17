package com.telemetry.alerting.application.query;

import java.time.Instant;
import java.util.UUID;

/** One timeline entry; {@code record} is its alert.state-changed.v1 JSON (the SSE data). */
public record TimelineEntryView(
        long timelineId,
        UUID alertId,
        String eventType,
        String fromState,
        String toState,
        String actor,
        String reason,
        Instant at,
        String record) {}
