package com.telemetry.alerting.adapters.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Row of table suppression_rule (spec 8.4). */
@Entity
@Table(name = "suppression_rule")
class SuppressionRuleEntity {

    @Id
    UUID id;

    @Column(name = "scope_type", nullable = false, updatable = false)
    String scopeType;

    @Column(name = "scope_value", nullable = false, updatable = false)
    String scopeValue;

    @Column(name = "expires_at", nullable = false, updatable = false)
    Instant expiresAt;

    @Column(nullable = false, updatable = false)
    String reason;

    @Column(name = "created_by", nullable = false, updatable = false)
    String createdBy;

    @Column(name = "created_at", nullable = false, updatable = false)
    Instant createdAt;

    @Column(nullable = false)
    boolean active;

    @Column(name = "ended_at")
    Instant endedAt;

    @Column(name = "ended_by")
    String endedBy;
}
