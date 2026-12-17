package com.telemetry.alerting.application.query;

import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.Severity;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** An alert as the API shows it (alerting-api.yaml, schema Alert). */
public record AlertView(
        UUID alertId,
        UUID episodeId,
        String serviceName,
        String instanceId,
        Severity severity,
        AlertState state,
        Instant openedAt,
        Instant detectedAt,
        Instant raisedAt,
        Instant acknowledgedAt,
        Instant closedAt,
        double peakProbability,
        String modelVersion,
        List<Explanation> explanation,
        boolean confirmed) {}
