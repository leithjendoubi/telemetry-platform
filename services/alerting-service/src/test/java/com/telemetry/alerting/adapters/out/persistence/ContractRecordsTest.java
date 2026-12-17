package com.telemetry.alerting.adapters.out.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.telemetry.alerting.Contracts;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.AlertChange;
import com.telemetry.alerting.domain.EpisodeRecord;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.FeedbackLabel;
import com.telemetry.alerting.domain.Reason;
import com.telemetry.alerting.domain.Subject;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The records this service publishes match libs/telemetry-contracts, and so do the contract's examples. */
class ContractRecordsTest {

    static final ContractRecords RECORDS = new ContractRecords(Contracts.MAPPER);
    static final Instant T0 = Instant.parse("2026-12-17T10:00:00.123Z");

    static Alert alert() {
        EpisodeRecord r = new EpisodeRecord(
                UUID.randomUUID(),
                EpisodeRecord.Type.OPENED,
                new Subject("checkout-api", "checkout-api-07"),
                T0,
                null,
                0.97,
                List.of(
                        new Explanation("httpLatencyP95Ms", 1300, 180, 9.1),
                        new Explanation("httpErrorRatePercent", 6, 0.4, 7.2),
                        new Explanation("cpuUsagePercent", 91, 35, 4.0)),
                "1.0.0-rc.1",
                UUID.randomUUID(),
                T0,
                T0.plusMillis(90));
        return Alert.raise(UUID.randomUUID(), r, null, T0.plusSeconds(1));
    }

    @Test
    void examplesOfTheContractAreValid() {
        assertThat(Contracts.errors("alert-state-changed.1.0.json", Contracts.example("alert-state-changed.json")))
                .isEmpty();
        assertThat(Contracts.errors("feedback-label.1.0.json", Contracts.example("feedback-label.json")))
                .isEmpty();
    }

    @Test
    void everyTimelineEntryIsAValidStateChangedRecord() {
        Alert a = alert();
        a.acknowledge(Actor.operator("jane"), Reason.none(), T0.plusSeconds(5));
        a.markFalsePositive(Actor.operator("jane"), new Reason("planned load test"), T0.plusSeconds(9));
        List<AlertChange> changes = a.takeChanges();
        assertThat(changes).hasSize(3);
        long id = 1;
        for (AlertChange c : changes) {
            String json = RECORDS.stateChanged(id++, a, c);
            assertThat(Contracts.errors("alert-state-changed.1.0.json", json))
                    .as(json)
                    .isEmpty();
        }
    }

    @Test
    void feedbackLabelsAreValidRecords() throws Exception {
        Alert a = alert();
        a.markFalsePositive(Actor.operator("jane"), new Reason("planned load test"), T0.plusSeconds(9));
        FeedbackLabel label = a.takeLabels().get(0);
        String json = RECORDS.feedback(label);
        assertThat(Contracts.errors("feedback-label.1.0.json", json)).as(json).isEmpty();
        JsonNode n = Contracts.MAPPER.readTree(json);
        assertThat(n.get("label").asInt()).isZero();
        assertThat(n.get("actorRole").asText()).isEqualTo("OPERATOR");
        assertThat(n.at("/subject/instanceId").asText()).isEqualTo("checkout-api-07");
    }

    @Test
    void theRaisedRecordHasANullFromState() throws Exception {
        Alert a = alert();
        AlertChange raised = a.takeChanges().get(0);
        JsonNode n = Contracts.MAPPER.readTree(RECORDS.stateChanged(7, a, raised));
        assertThat(n.get("fromState").isNull()).isTrue();
        assertThat(n.get("toState").asText()).isEqualTo("OPEN");
        assertThat(n.get("timelineId").asLong()).isEqualTo(7);
        assertThat(n.get("actor").asText()).isEqualTo("detection");
    }

    @Test
    void explanationRoundTrips() {
        Alert a = alert();
        assertThat(RECORDS.explanation(RECORDS.explanation(a.explanation()))).isEqualTo(a.explanation());
    }
}
