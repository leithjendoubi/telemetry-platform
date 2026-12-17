package com.telemetry.alerting.adapters.out.persistence;

import com.telemetry.alerting.application.port.AlertStore;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.AlertChange;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.FeedbackLabel;
import com.telemetry.alerting.domain.Severity;
import com.telemetry.alerting.domain.Subject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.persistence.EntityManager;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * {@link AlertStore} on Spring Data JPA (spec 6.5). Saving an alert writes, in the caller's transaction: the alert
 * row, one alert_event row per timeline entry, and one outbox row per entry and per feedback label (FR-ALR-05).
 */
public class JpaAlertStore implements AlertStore {

    private static final List<String> LIVE_STATES =
            List.of(AlertState.OPEN.name(), AlertState.ACKNOWLEDGED.name(), AlertState.SUPPRESSED.name());

    private final AlertJpaRepository repository;
    private final EntityManager em;
    private final JdbcTemplate jdbc;
    private final ContractRecords records;
    private final MeterRegistry registry;

    public JpaAlertStore(
            AlertJpaRepository repository,
            EntityManager em,
            JdbcTemplate jdbc,
            ContractRecords records,
            MeterRegistry registry) {
        this.repository = repository;
        this.em = em;
        this.jdbc = jdbc;
        this.records = records;
        this.registry = registry;
    }

    @Override
    public Optional<Alert> findById(UUID alertId) {
        return repository.findById(alertId).map(this::toDomain);
    }

    @Override
    public Optional<Alert> findByEpisodeId(UUID episodeId) {
        return repository.findByEpisodeId(episodeId).map(this::toDomain);
    }

    @Override
    public List<Alert> findLiveByInstance(String instanceId) {
        return repository.findByInstanceIdAndStateIn(instanceId, LIVE_STATES).stream()
                .map(this::toDomain)
                .toList();
    }

    @Override
    public List<UUID> findStale(Instant before, int limit) {
        return repository.findStale(LIVE_STATES, before, Limit.of(limit));
    }

    @Override
    public void save(Alert alert) {
        AlertEntity e = em.find(AlertEntity.class, alert.id());
        boolean isNew = e == null;
        if (isNew) {
            e = new AlertEntity();
            e.id = alert.id();
            e.episodeId = alert.episodeId();
            e.serviceName = alert.subject().serviceName();
            e.instanceId = alert.subject().instanceId();
            e.openedAt = alert.openedAt();
            e.detectedAt = alert.detectedAt();
            e.raisedAt = alert.raisedAt();
        } // else: the entity loaded by findById in this transaction; @Version stops a concurrent writer at flush
        e.severity = alert.severity().name();
        e.state = alert.state().name();
        e.acknowledgedAt = alert.acknowledgedAt();
        e.closedAt = alert.closedAt();
        e.lastEventTime = alert.lastEventTime();
        e.lastRecordAt = alert.lastRecordAt();
        e.peakProbability = alert.peakProbability();
        e.modelVersion = alert.modelVersion();
        e.explanation = records.explanation(alert.explanation());
        e.confirmed = alert.confirmed();
        if (isNew) {
            em.persist(e);
        }
        em.flush(); // the alert row exists (and its version is checked) before rows that refer to it

        for (AlertChange change : alert.takeChanges()) {
            long timelineId = jdbc.queryForObject("select nextval('alert_event_id_seq')", Long.class);
            String record = records.stateChanged(timelineId, alert, change);
            AlertEventEntity ev = new AlertEventEntity();
            ev.id = timelineId;
            ev.alertId = alert.id();
            ev.type = change.eventType().name();
            ev.fromState =
                    change.fromState() == null ? null : change.fromState().name();
            ev.toState = change.toState().name();
            ev.actor = change.actor().name();
            ev.reason = change.reason();
            ev.at = change.at();
            ev.payload = record;
            em.persist(ev);
            outbox(alert.id(), ContractRecords.STATE_CHANGED_TOPIC, alert.id().toString(), ev.type, record, ev.at);
            counter("alerting_timeline_entries_total", "type", ev.type).increment();
        }
        for (FeedbackLabel label : alert.takeLabels()) {
            outbox(
                    alert.id(),
                    ContractRecords.FEEDBACK_TOPIC,
                    label.subject().instanceId(),
                    ContractRecords.FEEDBACK_EVENT_TYPE,
                    records.feedback(label),
                    label.createdAt());
            counter("alerting_feedback_labels_total", "label", Integer.toString(label.label()))
                    .increment();
        }
        em.flush();
    }

    private void outbox(UUID aggregateId, String topic, String key, String type, String payload, Instant at) {
        jdbc.update(
                "insert into outbox (aggregate_id, topic, event_key, event_type, payload, created_at)"
                        + " values (?, ?, ?, ?, ?::jsonb, ?)",
                aggregateId,
                topic,
                key,
                type,
                payload,
                OffsetDateTime.ofInstant(at, ZoneOffset.UTC));
    }

    private Counter counter(String name, String tag, String value) {
        return Counter.builder(name).tag(tag, value).register(registry);
    }

    private Alert toDomain(AlertEntity e) {
        return Alert.restore(
                e.id,
                e.episodeId,
                new Subject(e.serviceName, e.instanceId),
                e.openedAt,
                e.detectedAt,
                e.raisedAt,
                AlertState.valueOf(e.state),
                Severity.valueOf(e.severity),
                e.acknowledgedAt,
                e.closedAt,
                e.lastEventTime,
                e.lastRecordAt,
                e.peakProbability,
                e.modelVersion,
                records.explanation(e.explanation),
                e.confirmed,
                e.version);
    }
}
