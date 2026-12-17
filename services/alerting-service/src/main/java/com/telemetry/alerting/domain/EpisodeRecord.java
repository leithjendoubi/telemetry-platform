package com.telemetry.alerting.domain;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** One anomaly.episode.v1 record, already checked against its contract (anomaly-episode.1.0.json). */
public record EpisodeRecord(
        UUID episodeId,
        Type type,
        Subject subject,
        Instant openedAt,
        Instant closedAt,
        double peakProbability,
        List<Explanation> explanation,
        String modelVersion,
        UUID triggerEventId,
        Instant eventTime,
        Instant detectedAt) {

    public enum Type {
        OPENED,
        UPDATED,
        CLOSED
    }

    public EpisodeRecord {
        Objects.requireNonNull(episodeId, "episodeId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(subject, "subject");
        Objects.requireNonNull(openedAt, "openedAt");
        Objects.requireNonNull(eventTime, "eventTime");
        Objects.requireNonNull(detectedAt, "detectedAt");
        explanation = List.copyOf(explanation);
    }
}
