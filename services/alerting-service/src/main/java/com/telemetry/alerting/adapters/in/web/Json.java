package com.telemetry.alerting.adapters.in.web;

import com.telemetry.alerting.application.query.AlertDetailView;
import com.telemetry.alerting.application.query.AlertView;
import com.telemetry.alerting.application.query.TimelineEntryView;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.OverrideType;
import com.telemetry.alerting.domain.ScopeType;
import com.telemetry.alerting.domain.Severity;
import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Request and response bodies of alerting-api.yaml. */
final class Json {

    private Json() {}

    record AcknowledgeRequest(String reason) {}

    record OverrideRequest(OverrideType type, String reason) {}

    record SuppressionRequest(ScopeType scopeType, String scopeValue, Integer ttlMinutes, String reason) {}

    record AlertPageJson(List<AlertView> items, String nextCursor) {}

    record TimelineEntryJson(
            long timelineId,
            String eventType,
            String fromState,
            String toState,
            String actor,
            String reason,
            Instant at) {

        static TimelineEntryJson of(TimelineEntryView v) {
            return new TimelineEntryJson(
                    v.timelineId(), v.eventType(), v.fromState(), v.toState(), v.actor(), v.reason(), v.at());
        }
    }

    record AlertDetailJson(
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
            boolean confirmed,
            List<TimelineEntryJson> timeline) {

        static AlertDetailJson of(AlertDetailView d) {
            AlertView a = d.alert();
            return new AlertDetailJson(
                    a.alertId(),
                    a.episodeId(),
                    a.serviceName(),
                    a.instanceId(),
                    a.severity(),
                    a.state(),
                    a.openedAt(),
                    a.detectedAt(),
                    a.raisedAt(),
                    a.acknowledgedAt(),
                    a.closedAt(),
                    a.peakProbability(),
                    a.modelVersion(),
                    a.explanation(),
                    a.confirmed(),
                    d.timeline().stream().map(TimelineEntryJson::of).toList());
        }
    }

    record SuppressionRuleJson(
            UUID ruleId,
            ScopeType scopeType,
            String scopeValue,
            Instant expiresAt,
            String reason,
            String createdBy,
            Instant createdAt,
            boolean active) {

        static SuppressionRuleJson of(SuppressionRule r, Instant now) {
            return new SuppressionRuleJson(
                    r.id(),
                    r.scopeType(),
                    r.scopeValue(),
                    r.expiresAt(),
                    r.reason(),
                    r.createdBy().name(),
                    r.createdAt(),
                    r.isActiveAt(now));
        }
    }
}
