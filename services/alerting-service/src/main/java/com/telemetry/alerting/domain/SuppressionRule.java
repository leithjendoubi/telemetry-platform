package com.telemetry.alerting.domain;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * SuppressionRule aggregate (spec 7.3, FR-ALR-03, 04): while active, new alerts of a service or an instance are
 * stored as SUPPRESSED and not notified. Its time to live is 15 minutes to 7 days; it ends by itself at
 * {@code expiresAt} or earlier by an operator, and is kept afterwards for the audit.
 */
public final class SuppressionRule {

    public static final Duration MIN_TTL = Duration.ofMinutes(15);
    public static final Duration MAX_TTL = Duration.ofDays(7);
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

    private final UUID id;
    private final ScopeType scopeType;
    private final String scopeValue;
    private final Instant expiresAt;
    private final String reason;
    private final Actor createdBy;
    private final Instant createdAt;
    private boolean active;
    private Instant endedAt;
    private String endedBy;

    private SuppressionRule(
            UUID id,
            ScopeType scopeType,
            String scopeValue,
            Instant expiresAt,
            String reason,
            Actor createdBy,
            Instant createdAt,
            boolean active,
            Instant endedAt,
            String endedBy) {
        this.id = Objects.requireNonNull(id);
        this.scopeType = Objects.requireNonNull(scopeType);
        this.scopeValue = Objects.requireNonNull(scopeValue);
        this.expiresAt = Objects.requireNonNull(expiresAt);
        this.reason = Objects.requireNonNull(reason);
        this.createdBy = Objects.requireNonNull(createdBy);
        this.createdAt = Objects.requireNonNull(createdAt);
        this.active = active;
        this.endedAt = endedAt;
        this.endedBy = endedBy;
    }

    public static SuppressionRule create(
            UUID id, ScopeType scopeType, String scopeValue, Duration ttl, Reason reason, Actor actor, Instant now) {
        if (scopeType == null) {
            throw new InvalidCommandException("scopeType is required");
        }
        if (scopeValue == null || !IDENTIFIER.matcher(scopeValue).matches()) {
            throw new InvalidCommandException("scopeValue must be a service name or an instance id");
        }
        if (ttl == null || ttl.compareTo(MIN_TTL) < 0 || ttl.compareTo(MAX_TTL) > 0) {
            throw new InvalidCommandException("a suppression lasts 15 minutes to 7 days");
        }
        Reason required = Reason.required(reason.text());
        return new SuppressionRule(
                id, scopeType, scopeValue, now.plus(ttl), required.text(), actor, now, true, null, null);
    }

    public static SuppressionRule restore(
            UUID id,
            ScopeType scopeType,
            String scopeValue,
            Instant expiresAt,
            String reason,
            Actor createdBy,
            Instant createdAt,
            boolean active,
            Instant endedAt,
            String endedBy) {
        return new SuppressionRule(
                id, scopeType, scopeValue, expiresAt, reason, createdBy, createdAt, active, endedAt, endedBy);
    }

    /** Active at {@code now}: not ended, and {@code now} before the expiry (expiry needs no background job). */
    public boolean isActiveAt(Instant now) {
        return active && now.isBefore(expiresAt);
    }

    public boolean matches(Subject subject, Instant now) {
        if (!isActiveAt(now)) {
            return false;
        }
        return switch (scopeType) {
            case SERVICE -> scopeValue.equals(subject.serviceName());
            case INSTANCE -> scopeValue.equals(subject.instanceId());
        };
    }

    /** An operator ends the rule now. False if it had ended already. */
    public boolean end(Actor actor, Instant now) {
        if (!isActiveAt(now)) {
            expire(now); // ended by its expiry already, not by this operator
            return false;
        }
        active = false;
        endedAt = now;
        endedBy = actor.name();
        return true;
    }

    /** Marks a rule whose time is up as ended (by the system, at its expiry). False if nothing changed. */
    public boolean expire(Instant now) {
        if (active && !now.isBefore(expiresAt)) {
            active = false;
            endedAt = expiresAt;
            endedBy = Actor.SYSTEM.name();
            return true;
        }
        return false;
    }

    /** "scope value (reason)" for the alert's timeline. */
    public String describe() {
        return scopeType + " " + scopeValue + " until " + expiresAt + " by " + createdBy.name() + ": " + reason;
    }

    public UUID id() {
        return id;
    }

    public ScopeType scopeType() {
        return scopeType;
    }

    public String scopeValue() {
        return scopeValue;
    }

    public Instant expiresAt() {
        return expiresAt;
    }

    public String reason() {
        return reason;
    }

    public Actor createdBy() {
        return createdBy;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public boolean active() {
        return active;
    }

    public Instant endedAt() {
        return endedAt;
    }

    public String endedBy() {
        return endedBy;
    }
}
