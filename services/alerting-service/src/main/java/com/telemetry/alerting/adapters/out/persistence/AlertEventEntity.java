package com.telemetry.alerting.adapters.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.Immutable;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

/**
 * Row of the append-only timeline alert_event (FR-ALR-02). The id is taken from the table's sequence before the
 * insert, so the stored record can carry its own timelineId.
 */
@Entity
@Immutable
@Table(name = "alert_event")
class AlertEventEntity {

    @Id
    Long id; // assigned by JpaAlertStore from alert_event_id_seq

    @Column(name = "alert_id", nullable = false)
    UUID alertId;

    @Column(nullable = false)
    String type;

    @Column(name = "from_state")
    String fromState;

    @Column(name = "to_state", nullable = false)
    String toState;

    @Column(nullable = false)
    String actor;

    String reason;

    @Column(nullable = false)
    Instant at;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false)
    String payload;
}
