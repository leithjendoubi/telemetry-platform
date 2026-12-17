package com.telemetry.alerting.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The state machine of spec 7.5 (Figure 4) and the invariants of spec 7.3. */
class AlertTest {

    static final Instant T0 = Instant.parse("2026-12-17T10:00:00Z");
    static final Subject SUBJECT = new Subject("checkout-api", "checkout-api-07");
    static final UUID EPISODE = UUID.fromString("6f1c2a1e-58d4-5b6e-9a51-3c0f0b7d2e44");
    static final Actor JANE = Actor.operator("jane");
    static final List<Explanation> WHY = List.of(
            new Explanation("httpLatencyP95Ms", 1300, 180, 9.1),
            new Explanation("httpErrorRatePercent", 6, 0.4, 7.2),
            new Explanation("cpuUsagePercent", 91, 35, 4.0));

    static EpisodeRecord record(EpisodeRecord.Type type, double peak, Instant eventTime, Instant closedAt) {
        return new EpisodeRecord(
                EPISODE,
                type,
                SUBJECT,
                T0,
                closedAt,
                peak,
                WHY,
                "1.0.0-rc.1",
                UUID.randomUUID(),
                eventTime,
                eventTime.plusMillis(80));
    }

    static EpisodeRecord opened(double peak) {
        return record(EpisodeRecord.Type.OPENED, peak, T0, null);
    }

    static Alert open() {
        Alert a = Alert.raise(UUID.randomUUID(), opened(0.6), null, T0.plusSeconds(1));
        a.takeChanges();
        return a;
    }

    static Alert inState(AlertState state) {
        Alert a = switch (state) {
            case OPEN -> open();
            case SUPPRESSED -> Alert.raise(UUID.randomUUID(), opened(0.6), "SERVICE checkout-api", T0);
            case ACKNOWLEDGED -> {
                Alert x = open();
                x.acknowledge(JANE, Reason.none(), T0.plusSeconds(5));
                yield x;
            }
            case FALSE_POSITIVE -> {
                Alert x = open();
                x.markFalsePositive(JANE, new Reason("planned load test"), T0.plusSeconds(5));
                yield x;
            }
            case RESOLVED -> {
                Alert x = open();
                x.applyEpisode(record(EpisodeRecord.Type.CLOSED, 0.6, T0.plusSeconds(90), T0.plusSeconds(90)), T0);
                yield x;
            }
        };
        a.takeChanges();
        a.takeLabels();
        assertThat(a.state()).isEqualTo(state);
        return a;
    }

    @Test
    void aNewEpisodeRaisesAnOpenAlertWithOneTimelineEntry() {
        Alert a = Alert.raise(UUID.randomUUID(), opened(0.6), null, T0.plusSeconds(1));
        assertThat(a.state()).isEqualTo(AlertState.OPEN);
        assertThat(a.severity()).isEqualTo(Severity.WARNING);
        List<AlertChange> changes = a.takeChanges();
        assertThat(changes).hasSize(1);
        assertThat(changes.get(0).eventType()).isEqualTo(AlertEventType.AlertRaised);
        assertThat(changes.get(0).fromState()).isNull();
        assertThat(changes.get(0).actor()).isEqualTo(Actor.DETECTION);
        assertThat(a.takeChanges()).isEmpty();
    }

    @Test
    void aMatchingSuppressionStoresTheAlertSuppressedNotDiscarded() {
        Alert a = Alert.raise(UUID.randomUUID(), opened(0.6), "SERVICE checkout-api", T0);
        assertThat(a.state()).isEqualTo(AlertState.SUPPRESSED);
        AlertChange c = a.takeChanges().get(0);
        assertThat(c.eventType()).isEqualTo(AlertEventType.AlertSuppressed);
        assertThat(c.reason()).contains("SERVICE checkout-api");
    }

    @Test
    void acknowledgeOnlyFromOpen() {
        Alert a = open();
        a.acknowledge(JANE, new Reason("looking"), T0.plusSeconds(10));
        assertThat(a.state()).isEqualTo(AlertState.ACKNOWLEDGED);
        assertThat(a.acknowledgedAt()).isEqualTo(T0.plusSeconds(10));
        AlertChange c = a.takeChanges().get(0);
        assertThat(c.actor()).isEqualTo(JANE);
        assertThat(c.reason()).isEqualTo("looking");
        for (AlertState s : List.of(
                AlertState.ACKNOWLEDGED, AlertState.SUPPRESSED, AlertState.RESOLVED, AlertState.FALSE_POSITIVE)) {
            Alert x = inState(s);
            assertThatThrownBy(() -> x.acknowledge(JANE, Reason.none(), T0))
                    .isInstanceOf(IllegalTransitionException.class);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = AlertState.class,
            names = {"OPEN", "ACKNOWLEDGED"})
    void falsePositiveFromOpenOrAcknowledgedGivesANegativeLabel(AlertState from) {
        Alert a = inState(from);
        a.markFalsePositive(JANE, new Reason("  planned load test  "), T0.plusSeconds(30));
        assertThat(a.state()).isEqualTo(AlertState.FALSE_POSITIVE);
        AlertChange c = a.takeChanges().get(0);
        assertThat(c.fromState()).isEqualTo(from);
        assertThat(c.reason()).isEqualTo("planned load test");
        List<FeedbackLabel> labels = a.takeLabels();
        assertThat(labels).hasSize(1);
        FeedbackLabel l = labels.get(0);
        assertThat(l.label()).isZero();
        assertThat(l.source()).isEqualTo(OverrideType.FALSE_POSITIVE);
        assertThat(l.from()).isEqualTo(T0);
        assertThat(l.subject()).isEqualTo(SUBJECT);
        assertThat(l.modelVersion()).isEqualTo("1.0.0-rc.1");
    }

    @ParameterizedTest
    @EnumSource(
            value = AlertState.class,
            names = {"SUPPRESSED", "RESOLVED", "FALSE_POSITIVE"})
    void falsePositiveIsRefusedElsewhere(AlertState from) {
        Alert a = inState(from);
        assertThatThrownBy(() -> a.markFalsePositive(JANE, new Reason("planned load test"), T0))
                .isInstanceOf(IllegalTransitionException.class);
        assertThat(a.takeLabels()).isEmpty();
    }

    @Test
    void aReasonOfAtLeast5CharactersIsRequiredForFalsePositive() {
        Alert a = open();
        assertThatThrownBy(() -> a.markFalsePositive(JANE, new Reason("  oops "), T0))
                .isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> a.markFalsePositive(JANE, Reason.none(), T0))
                .isInstanceOf(InvalidCommandException.class);
        assertThat(a.state()).isEqualTo(AlertState.OPEN);
        a.markFalsePositive(JANE, new Reason("noisy"), T0);
        assertThat(a.state()).isEqualTo(AlertState.FALSE_POSITIVE);
    }

    @ParameterizedTest
    @EnumSource(
            value = AlertState.class,
            names = {"OPEN", "ACKNOWLEDGED", "RESOLVED"})
    void confirmKeepsTheStateAndGivesAPositiveLabelOnce(AlertState from) {
        Alert a = inState(from);
        a.confirm(JANE, new Reason("real outage"), T0.plusSeconds(200));
        assertThat(a.state()).isEqualTo(from);
        assertThat(a.confirmed()).isTrue();
        AlertChange c = a.takeChanges().get(0);
        assertThat(c.eventType()).isEqualTo(AlertEventType.AlertConfirmed);
        assertThat(c.fromState()).isEqualTo(from);
        assertThat(c.toState()).isEqualTo(from);
        assertThat(a.takeLabels()).singleElement().satisfies(l -> {
            assertThat(l.label()).isEqualTo(1);
            assertThat(l.source()).isEqualTo(OverrideType.CONFIRMED);
        });
        assertThatThrownBy(() -> a.confirm(JANE, new Reason("real outage"), T0))
                .isInstanceOf(IllegalTransitionException.class);
    }

    @ParameterizedTest
    @EnumSource(
            value = AlertState.class,
            names = {"SUPPRESSED", "FALSE_POSITIVE"})
    void confirmIsRefusedElsewhere(AlertState from) {
        Alert a = inState(from);
        assertThatThrownBy(() -> a.confirm(JANE, new Reason("real outage"), T0))
                .isInstanceOf(IllegalTransitionException.class);
    }

    @ParameterizedTest
    @EnumSource(
            value = AlertState.class,
            names = {"OPEN", "ACKNOWLEDGED", "SUPPRESSED"})
    void episodeClosedResolvesOpenAcknowledgedAndSuppressed(AlertState from) {
        Alert a = inState(from);
        Instant closed = T0.plusSeconds(400);
        assertThat(a.applyEpisode(record(EpisodeRecord.Type.CLOSED, 0.6, closed, closed), T0.plusSeconds(401)))
                .isTrue();
        assertThat(a.state()).isEqualTo(AlertState.RESOLVED);
        assertThat(a.closedAt()).isEqualTo(closed);
        AlertChange c = a.takeChanges().get(0);
        assertThat(c.eventType()).isEqualTo(AlertEventType.AlertResolved);
        assertThat(c.fromState()).isEqualTo(from);
    }

    @Test
    void episodeClosedAfterFalsePositiveKeepsTheFinalState() {
        Alert a = inState(AlertState.FALSE_POSITIVE);
        Instant closed = T0.plusSeconds(400);
        assertThat(a.applyEpisode(record(EpisodeRecord.Type.CLOSED, 0.6, closed, closed), T0))
                .isTrue();
        assertThat(a.state()).isEqualTo(AlertState.FALSE_POSITIVE);
        assertThat(a.closedAt()).isEqualTo(closed); // the episode range is still recorded
        assertThat(a.takeChanges()).isEmpty();
    }

    @Test
    void repeatedOrOlderRecordsChangeNothing() {
        Alert a = open();
        assertThat(a.applyEpisode(opened(0.6), T0.plusSeconds(2))).isFalse();
        EpisodeRecord update = record(EpisodeRecord.Type.UPDATED, 0.8, T0.plusSeconds(60), null);
        assertThat(a.applyEpisode(update, T0.plusSeconds(61))).isTrue();
        a.takeChanges();
        assertThat(a.applyEpisode(update, T0.plusSeconds(62))).isFalse(); // redelivered
        assertThat(a.applyEpisode(record(EpisodeRecord.Type.UPDATED, 0.7, T0.plusSeconds(30), null), T0))
                .isFalse(); // older and lower
        assertThat(a.takeChanges()).isEmpty();
        Instant closed = T0.plusSeconds(100);
        EpisodeRecord close = record(EpisodeRecord.Type.CLOSED, 0.8, closed, closed);
        assertThat(a.applyEpisode(close, T0)).isTrue();
        assertThat(a.applyEpisode(close, T0)).isFalse();
        assertThat(a.takeChanges()).hasSize(1);
    }

    @Test
    void severityIsCriticalFromPeak095And3MinutesAndNeverDrops() {
        Alert a = open();
        a.applyEpisode(record(EpisodeRecord.Type.UPDATED, 0.97, T0.plusSeconds(170), null), T0);
        assertThat(a.severity()).isEqualTo(Severity.WARNING); // high peak, but only 170 s
        a.takeChanges();
        a.applyEpisode(record(EpisodeRecord.Type.UPDATED, 0.97, T0.plusSeconds(180), null), T0);
        assertThat(a.severity()).isEqualTo(Severity.CRITICAL);
        assertThat(a.takeChanges()).singleElement().satisfies(c -> {
            assertThat(c.eventType()).isEqualTo(AlertEventType.AlertEpisodeUpdated);
            assertThat(c.severity()).isEqualTo(Severity.CRITICAL);
            assertThat(c.reason()).contains("CRITICAL");
        });
        assertThat(Severity.of(0.949, T0, T0.plusSeconds(3600))).isEqualTo(Severity.WARNING);
        assertThat(Severity.of(0.95, T0, T0.plusSeconds(180))).isEqualTo(Severity.CRITICAL);
    }

    @Test
    void aFirstRecordThatIsAlreadyClosedRaisesAndResolves() {
        Instant closed = T0.plusSeconds(240);
        Alert a = Alert.raise(UUID.randomUUID(), record(EpisodeRecord.Type.CLOSED, 0.99, closed, closed), null, T0);
        assertThat(a.state()).isEqualTo(AlertState.RESOLVED);
        assertThat(a.severity()).isEqualTo(Severity.CRITICAL);
        assertThat(a.takeChanges())
                .extracting(AlertChange::eventType)
                .containsExactly(AlertEventType.AlertRaised, AlertEventType.AlertResolved);
    }

    @Test
    void systemResolutionSkipsFinalAlerts() {
        Alert a = inState(AlertState.ACKNOWLEDGED);
        assertThat(a.resolveBySystem("superseded", T0)).isTrue();
        assertThat(a.takeChanges()).singleElement().satisfies(c -> {
            assertThat(c.actor()).isEqualTo(Actor.SYSTEM);
            assertThat(c.reason()).isEqualTo("superseded");
        });
        assertThat(a.resolveBySystem("again", T0)).isFalse();
        assertThat(inState(AlertState.FALSE_POSITIVE).resolveBySystem("x", T0)).isFalse();
    }

    @Test
    void actorNamesAreChecked() {
        assertThatThrownBy(() -> Actor.operator("")).isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> Actor.operator("jane doe")).isInstanceOf(InvalidCommandException.class);
        assertThat(Actor.operator("jane.doe@ops").role()).isEqualTo(Actor.Role.OPERATOR);
    }

    @Test
    void reasonsAreTrimmedAndCapped() {
        assertThat(new Reason("   ").text()).isNull();
        assertThatThrownBy(() -> new Reason("x".repeat(1001))).isInstanceOf(InvalidCommandException.class);
    }
}
