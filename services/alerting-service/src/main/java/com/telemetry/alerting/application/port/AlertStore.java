package com.telemetry.alerting.application.port;

import com.telemetry.alerting.domain.Alert;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Persistence of the Alert aggregate (spec 7.3 AlertRepository). Called inside a transaction. */
public interface AlertStore {

    Optional<Alert> findById(UUID alertId);

    Optional<Alert> findByEpisodeId(UUID episodeId);

    /** Alerts of the instance that are not final (OPEN, ACKNOWLEDGED, SUPPRESSED). */
    List<Alert> findLiveByInstance(String instanceId);

    /** Ids of non-final alerts whose last episode record was applied before {@code before}. */
    List<UUID> findStale(Instant before, int limit);

    /**
     * Stores the alert and, in the same transaction, the timeline entries and feedback labels it collected:
     * alert_event rows plus their alert.state-changed.v1 / feedback.label.v1 outbox rows (FR-ALR-05). A concurrent
     * change of the same alert fails with an optimistic-lock error.
     */
    void save(Alert alert);
}
