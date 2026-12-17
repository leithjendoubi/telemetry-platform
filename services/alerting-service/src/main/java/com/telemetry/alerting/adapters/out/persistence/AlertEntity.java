package com.telemetry.alerting.adapters.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

/** Row of table alert (spec 8.4). Mapped to and from the domain {@code Alert} by {@link JpaAlertStore}. */
@Entity
@Table(name = "alert")
class AlertEntity {

    @Id
    UUID id;

    @Column(name = "episode_id", nullable = false, updatable = false)
    UUID episodeId;

    @Column(name = "service_name", nullable = false, updatable = false)
    String serviceName;

    @Column(name = "instance_id", nullable = false, updatable = false)
    String instanceId;

    @Column(nullable = false)
    String severity;

    @Column(nullable = false)
    String state;

    @Column(name = "opened_at", nullable = false, updatable = false)
    Instant openedAt;

    @Column(name = "detected_at", nullable = false, updatable = false)
    Instant detectedAt;

    @Column(name = "raised_at", nullable = false, updatable = false)
    Instant raisedAt;

    @Column(name = "acknowledged_at")
    Instant acknowledgedAt;

    @Column(name = "closed_at")
    Instant closedAt;

    @Column(name = "last_event_time", nullable = false)
    Instant lastEventTime;

    @Column(name = "last_record_at", nullable = false)
    Instant lastRecordAt;

    @Column(name = "peak_probability", nullable = false)
    double peakProbability;

    @Column(name = "model_version", nullable = false)
    String modelVersion;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false)
    String explanation;

    @Column(nullable = false)
    boolean confirmed;

    @Version
    long version;
}
