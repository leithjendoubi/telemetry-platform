package com.telemetry.alerting.application;

import com.telemetry.alerting.application.port.AlertStore;
import com.telemetry.alerting.application.port.Notifications;
import com.telemetry.alerting.application.port.SuppressionRuleStore;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.EpisodeRecord;
import com.telemetry.alerting.domain.OverrideType;
import com.telemetry.alerting.domain.Reason;
import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.transaction.annotation.Transactional;

/**
 * Use cases of the Alert aggregate. Every public method is one transaction: the alert, its timeline entries, its
 * outbox rows and its notification are stored together or not at all (FR-ALR-05).
 */
public class AlertService {

    /** What applying an episode record did (for metrics and tests). */
    public enum Outcome {
        RAISED,
        RAISED_SUPPRESSED,
        UPDATED,
        IGNORED
    }

    private final AlertStore alerts;
    private final SuppressionRuleStore rules;
    private final Notifications notifications;
    private final TimeSource time;
    private final Duration staleAfter;

    public AlertService(
            AlertStore alerts,
            SuppressionRuleStore rules,
            Notifications notifications,
            TimeSource time,
            Duration staleAfter) {
        this.alerts = alerts;
        this.rules = rules;
        this.notifications = notifications;
        this.time = time;
        this.staleAfter = staleAfter;
    }

    /**
     * Applies one anomaly.episode.v1 record (FR-ALR-01). Idempotent: a record seen before changes nothing, so a
     * replay after a crash or a redelivery gives no duplicate alert and no duplicate timeline entry.
     */
    @Transactional
    public Outcome onEpisode(EpisodeRecord record) {
        Instant now = time.now();
        Optional<Alert> known = alerts.findByEpisodeId(record.episodeId());
        if (known.isPresent()) {
            Alert alert = known.get();
            if (!alert.applyEpisode(record, now)) {
                return Outcome.IGNORED;
            }
            alerts.save(alert);
            return Outcome.UPDATED;
        }
        // Detection has at most one open episode per instance (ADR-0019): a newer episode means the older one can
        // no longer be closed by detection (it was lost in a restart). Resolve it, so it does not stay open forever.
        for (Alert older : alerts.findLiveByInstance(record.subject().instanceId())) {
            if (older.openedAt().isBefore(record.openedAt())
                    && older.resolveBySystem("superseded by episode " + record.episodeId(), now)) {
                alerts.save(older);
            }
        }
        String suppressedBy = rules.findActive(now).stream()
                .filter(rule -> rule.matches(record.subject(), now))
                .findFirst()
                .map(SuppressionRule::describe)
                .orElse(null);
        Alert alert = Alert.raise(UUID.randomUUID(), record, suppressedBy, now);
        alerts.save(alert);
        if (alert.state() == AlertState.OPEN) {
            notifications.alertRaised(alert); // FR-ALR-04: never for SUPPRESSED
        }
        return suppressedBy == null ? Outcome.RAISED : Outcome.RAISED_SUPPRESSED;
    }

    @Transactional
    public void acknowledge(UUID alertId, Actor actor, Reason reason) {
        Alert alert = load(alertId);
        alert.acknowledge(actor, reason, time.now());
        alerts.save(alert);
    }

    @Transactional
    public void override(UUID alertId, OverrideType type, Actor actor, Reason reason) {
        Alert alert = load(alertId);
        switch (type) {
            case FALSE_POSITIVE -> alert.markFalsePositive(actor, reason, time.now());
            case CONFIRMED -> alert.confirm(actor, reason, time.now());
            default -> throw new IllegalArgumentException("unknown override " + type);
        }
        alerts.save(alert);
    }

    /** Ids of alerts whose episode had no record for {@code staleAfter} (24 h): candidates for {@link #resolveStale}. */
    @Transactional(readOnly = true)
    public List<UUID> staleAlerts(int limit) {
        return alerts.findStale(time.now().minus(staleAfter), limit);
    }

    /** Resolves one alert whose episode will not be closed any more (ADR-0020). False if it changed meanwhile. */
    @Transactional
    public boolean resolveStale(UUID alertId) {
        Instant now = time.now();
        Alert alert = load(alertId);
        if (alert.lastRecordAt().isAfter(now.minus(staleAfter))) {
            return false;
        }
        boolean resolved = alert.resolveBySystem("no episode record for " + staleAfter.toHours() + " h", now);
        if (resolved) {
            alerts.save(alert);
        }
        return resolved;
    }

    private Alert load(UUID alertId) {
        return alerts.findById(alertId).orElseThrow(() -> new AlertNotFoundException("no alert " + alertId));
    }
}
