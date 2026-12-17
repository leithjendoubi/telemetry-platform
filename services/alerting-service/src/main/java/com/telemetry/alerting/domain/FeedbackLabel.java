package com.telemetry.alerting.domain;

import java.time.Instant;
import java.util.UUID;

/**
 * FeedbackLabelCreated (spec 7.3, 7.5): an operator's correction over the episode's time range. FALSE_POSITIVE
 * gives label 0, CONFIRMED label 1 (the dataset's label column, spec 9.2).
 */
public record FeedbackLabel(
        UUID labelId,
        UUID alertId,
        UUID episodeId,
        Subject subject,
        Instant from,
        Instant to,
        int label,
        OverrideType source,
        Actor actor,
        String reason,
        String modelVersion,
        Instant createdAt) {}
