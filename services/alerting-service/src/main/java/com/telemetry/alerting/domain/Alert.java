package com.telemetry.alerting.domain;

import static com.telemetry.alerting.domain.AlertState.ACKNOWLEDGED;
import static com.telemetry.alerting.domain.AlertState.FALSE_POSITIVE;
import static com.telemetry.alerting.domain.AlertState.OPEN;
import static com.telemetry.alerting.domain.AlertState.RESOLVED;
import static com.telemetry.alerting.domain.AlertState.SUPPRESSED;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * The Alert aggregate (spec 7.3): one per detection episode, with the state machine of spec 7.5 (Figure 4).
 *
 * <pre>
 *   new episode ---------------------------&gt; OPEN        (no active suppression rule matches)
 *   new episode ---------------------------&gt; SUPPRESSED  (an active rule matches; never notified)
 *   OPEN ---------- acknowledge -----------&gt; ACKNOWLEDGED
 *   OPEN, ACKNOWLEDGED -- false positive --&gt; FALSE_POSITIVE   (negative feedback label)
 *   OPEN, ACKNOWLEDGED, SUPPRESSED -- episode closed --&gt; RESOLVED
 *   FALSE_POSITIVE, RESOLVED: final.  CONFIRMED (OPEN, ACKNOWLEDGED, RESOLVED; once): positive label, same state.
 * </pre>
 *
 * Every change appends an {@link AlertChange} to the timeline (actor, time, reason); overrides also create a
 * {@link FeedbackLabel}. Both are collected here and taken by the application layer, which stores them together
 * with the alert in one transaction (outbox, FR-ALR-05). Episode records are applied idempotently: a repeated or
 * older record changes nothing (FR-ALR-01, at-least-once delivery).
 */
public final class Alert {

    private static final Set<AlertState> CAN_ACKNOWLEDGE = EnumSet.of(OPEN);
    private static final Set<AlertState> CAN_MARK_FALSE_POSITIVE = EnumSet.of(OPEN, ACKNOWLEDGED);
    private static final Set<AlertState> CAN_CONFIRM = EnumSet.of(OPEN, ACKNOWLEDGED, RESOLVED);

    private final UUID id;
    private final UUID episodeId;
    private final Subject subject;
    private final Instant openedAt;
    private final Instant detectedAt;
    private final Instant raisedAt;
    private AlertState state;
    private Severity severity;
    private Instant acknowledgedAt;
    private Instant closedAt;
    private Instant lastEventTime;
    private Instant lastRecordAt;
    private double peakProbability;
    private String modelVersion;
    private List<Explanation> explanation;
    private boolean confirmed;
    private final long version;

    private final List<AlertChange> changes = new ArrayList<>();
    private final List<FeedbackLabel> labels = new ArrayList<>();

    private Alert(
            UUID id,
            UUID episodeId,
            Subject subject,
            Instant openedAt,
            Instant detectedAt,
            Instant raisedAt,
            AlertState state,
            Severity severity,
            Instant acknowledgedAt,
            Instant closedAt,
            Instant lastEventTime,
            Instant lastRecordAt,
            double peakProbability,
            String modelVersion,
            List<Explanation> explanation,
            boolean confirmed,
            long version) {
        this.id = Objects.requireNonNull(id);
        this.episodeId = Objects.requireNonNull(episodeId);
        this.subject = Objects.requireNonNull(subject);
        this.openedAt = Objects.requireNonNull(openedAt);
        this.detectedAt = Objects.requireNonNull(detectedAt);
        this.raisedAt = Objects.requireNonNull(raisedAt);
        this.state = Objects.requireNonNull(state);
        this.severity = Objects.requireNonNull(severity);
        this.acknowledgedAt = acknowledgedAt;
        this.closedAt = closedAt;
        this.lastEventTime = Objects.requireNonNull(lastEventTime);
        this.lastRecordAt = Objects.requireNonNull(lastRecordAt);
        this.peakProbability = peakProbability;
        this.modelVersion = Objects.requireNonNull(modelVersion);
        this.explanation = List.copyOf(explanation);
        this.confirmed = confirmed;
        this.version = version;
    }

    /**
     * A new alert for an episode seen for the first time. {@code suppressedBy} is the reason of the matching active
     * suppression rule, or null (FR-ALR-04: a suppressed alert is stored, never discarded). A first record that is
     * already CLOSED (the opening one was lost) raises the alert and resolves it at once.
     */
    public static Alert raise(UUID id, EpisodeRecord record, String suppressedBy, Instant now) {
        AlertState initial = suppressedBy == null ? OPEN : SUPPRESSED;
        Alert alert = new Alert(
                id,
                record.episodeId(),
                record.subject(),
                record.openedAt(),
                record.detectedAt(),
                now,
                initial,
                Severity.WARNING,
                null,
                null,
                record.eventTime(),
                now,
                record.peakProbability(),
                record.modelVersion(),
                record.explanation(),
                false,
                0);
        alert.severity = Severity.of(alert.peakProbability, alert.openedAt, alert.lastEventTime);
        alert.record(
                initial == OPEN ? AlertEventType.AlertRaised : AlertEventType.AlertSuppressed,
                null,
                initial,
                Actor.DETECTION,
                suppressedBy == null ? null : "suppressed: " + suppressedBy,
                now);
        if (record.type() == EpisodeRecord.Type.CLOSED) {
            alert.applyEpisode(record, now);
        }
        return alert;
    }

    /** Rebuilds a stored alert (persistence adapter); no timeline entries. */
    public static Alert restore(
            UUID id,
            UUID episodeId,
            Subject subject,
            Instant openedAt,
            Instant detectedAt,
            Instant raisedAt,
            AlertState state,
            Severity severity,
            Instant acknowledgedAt,
            Instant closedAt,
            Instant lastEventTime,
            Instant lastRecordAt,
            double peakProbability,
            String modelVersion,
            List<Explanation> explanation,
            boolean confirmed,
            long version) {
        return new Alert(
                id,
                episodeId,
                subject,
                openedAt,
                detectedAt,
                raisedAt,
                state,
                severity,
                acknowledgedAt,
                closedAt,
                lastEventTime,
                lastRecordAt,
                peakProbability,
                modelVersion,
                explanation,
                confirmed,
                version);
    }

    /**
     * Applies a later record of the same episode. Returns false when it changes nothing (a repeat, or older than what
     * was applied already), so the caller stores nothing (idempotency, FR-ALR-01).
     */
    public boolean applyEpisode(EpisodeRecord record, Instant now) {
        if (!record.episodeId().equals(episodeId)) {
            throw new IllegalArgumentException(
                    "record of episode " + record.episodeId() + " for alert of " + episodeId);
        }
        boolean changed = false;
        if (record.eventTime().isAfter(lastEventTime)) {
            lastEventTime = record.eventTime();
            lastRecordAt = now;
            changed = true;
        }
        boolean newPeak = record.peakProbability() > peakProbability;
        if (newPeak) {
            peakProbability = record.peakProbability();
            explanation = List.copyOf(record.explanation());
            changed = true;
        }
        boolean closing = record.type() == EpisodeRecord.Type.CLOSED && closedAt == null;
        if (closing) {
            closedAt = record.closedAt() != null ? record.closedAt() : record.eventTime();
            changed = true;
        }
        boolean severityRose = raiseSeverity();
        if (closing && !state.isFinal()) {
            AlertState from = state;
            state = RESOLVED;
            record(AlertEventType.AlertResolved, from, RESOLVED, Actor.DETECTION, "episode closed", now);
        } else if ((newPeak || severityRose) && !state.isFinal()) {
            String why = String.format(Locale.ROOT, "peak probability %.3f", peakProbability)
                    + (severityRose ? ", severity CRITICAL" : "");
            record(AlertEventType.AlertEpisodeUpdated, state, state, Actor.DETECTION, why, now);
        }
        return changed || severityRose;
    }

    /** OPEN -> ACKNOWLEDGED. */
    public void acknowledge(Actor actor, Reason reason, Instant now) {
        require(CAN_ACKNOWLEDGE, "acknowledge");
        acknowledgedAt = now;
        state = ACKNOWLEDGED;
        record(AlertEventType.AlertAcknowledged, OPEN, ACKNOWLEDGED, actor, reason.text(), now);
    }

    /** OPEN or ACKNOWLEDGED -> FALSE_POSITIVE, with a negative feedback label over the episode (spec 7.5). */
    public void markFalsePositive(Actor actor, Reason reason, Instant now) {
        Reason required = Reason.required(reason.text());
        require(CAN_MARK_FALSE_POSITIVE, "mark as false positive");
        AlertState from = state;
        state = FALSE_POSITIVE;
        record(AlertEventType.AlertMarkedFalsePositive, from, FALSE_POSITIVE, actor, required.text(), now);
        label(OverrideType.FALSE_POSITIVE, 0, actor, required.text(), now);
    }

    /** Confirmed true positive: a positive feedback label, the state stays (spec 7.5). At most once per alert. */
    public void confirm(Actor actor, Reason reason, Instant now) {
        Reason required = Reason.required(reason.text());
        require(CAN_CONFIRM, "confirm");
        if (confirmed) {
            throw new IllegalTransitionException("alert " + id + " is already confirmed");
        }
        confirmed = true;
        record(AlertEventType.AlertConfirmed, state, state, actor, required.text(), now);
        label(OverrideType.CONFIRMED, 1, actor, required.text(), now);
    }

    /**
     * Resolution when detection can no longer close the episode (ADR-0020: it was replaced by a newer episode of the
     * same instance, or no record came for too long). Returns false if the alert is already final.
     */
    public boolean resolveBySystem(String reason, Instant now) {
        if (state.isFinal()) {
            return false;
        }
        AlertState from = state;
        state = RESOLVED;
        record(AlertEventType.AlertResolved, from, RESOLVED, Actor.SYSTEM, reason, now);
        return true;
    }

    /** Timeline entries since the last call, oldest first. */
    public List<AlertChange> takeChanges() {
        List<AlertChange> out = List.copyOf(changes);
        changes.clear();
        return out;
    }

    /** Feedback labels since the last call. */
    public List<FeedbackLabel> takeLabels() {
        List<FeedbackLabel> out = List.copyOf(labels);
        labels.clear();
        return out;
    }

    private boolean raiseSeverity() {
        Instant end = closedAt != null ? closedAt : lastEventTime;
        if (severity == Severity.WARNING && Severity.of(peakProbability, openedAt, end) == Severity.CRITICAL) {
            severity = Severity.CRITICAL; // never lowered: peak and duration only grow
            return true;
        }
        return false;
    }

    private void require(Set<AlertState> allowed, String command) {
        if (!allowed.contains(state)) {
            throw new IllegalTransitionException("cannot " + command + " an alert in state " + state);
        }
    }

    private void record(AlertEventType type, AlertState from, AlertState to, Actor actor, String reason, Instant at) {
        changes.add(new AlertChange(type, from, to, severity, actor, reason, at));
    }

    private void label(OverrideType source, int value, Actor actor, String reason, Instant now) {
        Instant to = closedAt != null ? closedAt : lastEventTime;
        labels.add(new FeedbackLabel(
                UUID.randomUUID(),
                id,
                episodeId,
                subject,
                openedAt,
                to,
                value,
                source,
                actor,
                reason,
                modelVersion,
                now));
    }

    public UUID id() {
        return id;
    }

    public UUID episodeId() {
        return episodeId;
    }

    public Subject subject() {
        return subject;
    }

    public Instant openedAt() {
        return openedAt;
    }

    public Instant detectedAt() {
        return detectedAt;
    }

    public Instant raisedAt() {
        return raisedAt;
    }

    public AlertState state() {
        return state;
    }

    public Severity severity() {
        return severity;
    }

    public Instant acknowledgedAt() {
        return acknowledgedAt;
    }

    public Instant closedAt() {
        return closedAt;
    }

    public Instant lastEventTime() {
        return lastEventTime;
    }

    public Instant lastRecordAt() {
        return lastRecordAt;
    }

    public double peakProbability() {
        return peakProbability;
    }

    public String modelVersion() {
        return modelVersion;
    }

    public List<Explanation> explanation() {
        return explanation;
    }

    public boolean confirmed() {
        return confirmed;
    }

    public long version() {
        return version;
    }
}
