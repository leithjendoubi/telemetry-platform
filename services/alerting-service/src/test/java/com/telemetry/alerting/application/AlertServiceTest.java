package com.telemetry.alerting.application;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.telemetry.alerting.application.AlertService.Outcome;
import com.telemetry.alerting.application.port.AlertStore;
import com.telemetry.alerting.application.port.Notifications;
import com.telemetry.alerting.application.port.SuppressionRuleStore;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.AlertChange;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.EpisodeRecord;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.FeedbackLabel;
import com.telemetry.alerting.domain.OverrideType;
import com.telemetry.alerting.domain.Reason;
import com.telemetry.alerting.domain.ScopeType;
import com.telemetry.alerting.domain.Subject;
import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Use cases with in-memory ports: idempotency, suppression, notification, superseded and stale episodes. */
class AlertServiceTest {

    static final Instant T0 = Instant.parse("2026-12-17T10:00:00Z");

    static class MutableClock extends Clock {
        Instant now = T0;

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    static class MemoryAlerts implements AlertStore {
        final Map<UUID, Alert> byId = new LinkedHashMap<>();
        final List<AlertChange> timeline = new ArrayList<>();
        final List<FeedbackLabel> labels = new ArrayList<>();

        @Override
        public Optional<Alert> findById(UUID alertId) {
            return Optional.ofNullable(byId.get(alertId));
        }

        @Override
        public Optional<Alert> findByEpisodeId(UUID episodeId) {
            return byId.values().stream()
                    .filter(a -> a.episodeId().equals(episodeId))
                    .findFirst();
        }

        @Override
        public List<Alert> findLiveByInstance(String instanceId) {
            return byId.values().stream()
                    .filter(a -> a.subject().instanceId().equals(instanceId)
                            && !a.state().isFinal())
                    .toList();
        }

        @Override
        public List<UUID> findStale(Instant before, int limit) {
            return byId.values().stream()
                    .filter(a -> !a.state().isFinal() && a.lastRecordAt().isBefore(before))
                    .map(Alert::id)
                    .limit(limit)
                    .toList();
        }

        @Override
        public void save(Alert alert) {
            byId.put(alert.id(), alert);
            timeline.addAll(alert.takeChanges());
            labels.addAll(alert.takeLabels());
        }
    }

    static class MemoryRules implements SuppressionRuleStore {
        final Map<UUID, SuppressionRule> rules = new LinkedHashMap<>();

        @Override
        public List<SuppressionRule> findActive(Instant now) {
            return rules.values().stream().filter(r -> r.isActiveAt(now)).toList();
        }

        @Override
        public List<SuppressionRule> findExpired(Instant now) {
            return rules.values().stream()
                    .filter(r -> r.active() && !r.isActiveAt(now))
                    .toList();
        }

        @Override
        public List<SuppressionRule> findAll(Boolean active, Instant now) {
            return List.copyOf(rules.values());
        }

        @Override
        public Optional<SuppressionRule> findById(UUID ruleId) {
            return Optional.ofNullable(rules.get(ruleId));
        }

        @Override
        public void save(SuppressionRule rule) {
            rules.put(rule.id(), rule);
        }
    }

    final MutableClock clock = new MutableClock();
    final MemoryAlerts alerts = new MemoryAlerts();
    final MemoryRules rules = new MemoryRules();
    final List<UUID> notified = new ArrayList<>();
    final Notifications notifications = a -> notified.add(a.id());
    final TimeSource time = new TimeSource(clock);
    final AlertService service = new AlertService(alerts, rules, notifications, time, Duration.ofHours(24));
    final SuppressionService suppressions = new SuppressionService(rules, time);

    static EpisodeRecord record(UUID episode, String instance, EpisodeRecord.Type type, Instant openedAt, Instant at) {
        return new EpisodeRecord(
                episode,
                type,
                new Subject(instance.replaceAll("-\\d+$", ""), instance),
                openedAt,
                type == EpisodeRecord.Type.CLOSED ? at : null,
                0.7,
                List.of(new Explanation("cpuUsagePercent", 95, 40, 5.0)),
                "1.0.0-rc.1",
                UUID.randomUUID(),
                at,
                at.plusMillis(50));
    }

    @Test
    void theSameRecordTwiceGivesOneAlertAndOneNotification() {
        UUID ep = UUID.randomUUID();
        EpisodeRecord opened = record(ep, "checkout-api-07", EpisodeRecord.Type.OPENED, T0, T0);
        assertThat(service.onEpisode(opened)).isEqualTo(Outcome.RAISED);
        assertThat(service.onEpisode(opened)).isEqualTo(Outcome.IGNORED);
        assertThat(alerts.byId).hasSize(1);
        assertThat(alerts.timeline).hasSize(1);
        assertThat(notified).hasSize(1);
        EpisodeRecord closed = record(ep, "checkout-api-07", EpisodeRecord.Type.CLOSED, T0, T0.plusSeconds(300));
        assertThat(service.onEpisode(closed)).isEqualTo(Outcome.UPDATED);
        assertThat(service.onEpisode(closed)).isEqualTo(Outcome.IGNORED);
        assertThat(alerts.byId.values())
                .singleElement()
                .extracting(Alert::state)
                .isEqualTo(AlertState.RESOLVED);
    }

    @Test
    void suppressedAlertsAreStoredAndNotNotifiedUntilTheRuleExpires() {
        suppressions.create(
                ScopeType.SERVICE,
                "checkout-api",
                Duration.ofMinutes(15),
                new Reason("deploy window"),
                Actor.operator("jane"));
        assertThat(service.onEpisode(record(UUID.randomUUID(), "checkout-api-01", EpisodeRecord.Type.OPENED, T0, T0)))
                .isEqualTo(Outcome.RAISED_SUPPRESSED);
        assertThat(service.onEpisode(record(UUID.randomUUID(), "payment-api-01", EpisodeRecord.Type.OPENED, T0, T0)))
                .isEqualTo(Outcome.RAISED);
        assertThat(notified).hasSize(1);

        clock.now = T0.plus(Duration.ofMinutes(15)); // AT-07: the rule ends by itself
        Instant t = clock.now;
        assertThat(service.onEpisode(record(UUID.randomUUID(), "checkout-api-02", EpisodeRecord.Type.OPENED, t, t)))
                .isEqualTo(Outcome.RAISED);
        assertThat(notified).hasSize(2);
        assertThat(suppressions.expireDue()).isEqualTo(1);
        assertThat(alerts.byId.values())
                .extracting(Alert::state)
                .containsExactly(AlertState.SUPPRESSED, AlertState.OPEN, AlertState.OPEN);
    }

    @Test
    void aNewerEpisodeOfTheSameInstanceResolvesTheOlderAlert() {
        UUID first = UUID.randomUUID();
        service.onEpisode(record(first, "checkout-api-07", EpisodeRecord.Type.OPENED, T0, T0));
        service.onEpisode(record(UUID.randomUUID(), "checkout-api-08", EpisodeRecord.Type.OPENED, T0, T0));
        Instant later = T0.plusSeconds(3600);
        clock.now = later;
        service.onEpisode(record(UUID.randomUUID(), "checkout-api-07", EpisodeRecord.Type.OPENED, later, later));
        Alert old = alerts.findByEpisodeId(first).orElseThrow();
        assertThat(old.state()).isEqualTo(AlertState.RESOLVED);
        assertThat(alerts.timeline)
                .filteredOn(c -> c.actor().equals(Actor.SYSTEM))
                .singleElement()
                .satisfies(c -> assertThat(c.reason()).startsWith("superseded by episode"));
        assertThat(alerts.findLiveByInstance("checkout-api-08")).hasSize(1); // other instances untouched
    }

    @Test
    void alertsWithoutRecordsFor24HoursAreResolvedByTheSystem() {
        UUID ep = UUID.randomUUID();
        service.onEpisode(record(ep, "checkout-api-07", EpisodeRecord.Type.OPENED, T0, T0));
        clock.now = T0.plus(Duration.ofHours(24)).minusSeconds(1);
        assertThat(service.staleAlerts(10)).isEmpty();
        clock.now = T0.plus(Duration.ofHours(24)).plusSeconds(1);
        List<UUID> stale = service.staleAlerts(10);
        assertThat(stale).hasSize(1);
        assertThat(service.resolveStale(stale.get(0))).isTrue();
        assertThat(alerts.findByEpisodeId(ep).orElseThrow().state()).isEqualTo(AlertState.RESOLVED);
        assertThat(service.staleAlerts(10)).isEmpty();
    }

    @Test
    void commandsOnUnknownAlertsAreNotFound() {
        assertThatThrownBy(() -> service.acknowledge(UUID.randomUUID(), Actor.operator("jane"), Reason.none()))
                .isInstanceOf(AlertNotFoundException.class);
        assertThatThrownBy(() -> service.override(
                        UUID.randomUUID(), OverrideType.CONFIRMED, Actor.operator("jane"), new Reason("real one")))
                .isInstanceOf(AlertNotFoundException.class);
    }

    @Test
    void falsePositiveOverrideStoresALabel() {
        service.onEpisode(record(UUID.randomUUID(), "checkout-api-07", EpisodeRecord.Type.OPENED, T0, T0));
        UUID id = alerts.byId.keySet().iterator().next();
        service.override(id, OverrideType.FALSE_POSITIVE, Actor.operator("jane"), new Reason("load test"));
        assertThat(alerts.labels)
                .singleElement()
                .extracting(FeedbackLabel::label)
                .isEqualTo(0);
    }
}
