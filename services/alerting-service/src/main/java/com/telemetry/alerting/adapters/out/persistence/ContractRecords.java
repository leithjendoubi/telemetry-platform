package com.telemetry.alerting.adapters.out.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.AlertChange;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.FeedbackLabel;
import java.util.List;

/**
 * Builds the Kafka record values of libs/telemetry-contracts: alert-state-changed.1.0.json and
 * feedback-label.1.0.json. The contract tests check the output against those schemas.
 */
public class ContractRecords {

    public static final String STATE_CHANGED_TOPIC = "alert.state-changed.v1";
    public static final String FEEDBACK_TOPIC = "feedback.label.v1";
    public static final String FEEDBACK_EVENT_TYPE = "FeedbackLabelCreated";

    private final ObjectMapper mapper;

    public ContractRecords(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String stateChanged(long timelineId, Alert alert, AlertChange change) {
        ObjectNode n = mapper.createObjectNode();
        n.put("timelineId", timelineId);
        n.put("alertId", alert.id().toString());
        n.put("episodeId", alert.episodeId().toString());
        subject(n, alert.subject().serviceName(), alert.subject().instanceId());
        n.put("eventType", change.eventType().name());
        if (change.fromState() == null) {
            n.putNull("fromState");
        } else {
            n.put("fromState", change.fromState().name());
        }
        n.put("toState", change.toState().name());
        n.put("severity", change.severity().name());
        n.put("actor", change.actor().name());
        n.put("reason", change.reason());
        n.put("at", change.at().toString());
        return write(n);
    }

    public String feedback(FeedbackLabel label) {
        ObjectNode n = mapper.createObjectNode();
        n.put("labelId", label.labelId().toString());
        n.put("alertId", label.alertId().toString());
        n.put("episodeId", label.episodeId().toString());
        subject(n, label.subject().serviceName(), label.subject().instanceId());
        n.put("from", label.from().toString());
        n.put("to", label.to().toString());
        n.put("label", label.label());
        n.put("source", label.source().name());
        n.put("actor", label.actor().name());
        n.put("actorRole", label.actor().role().name());
        n.put("reason", label.reason());
        n.put("modelVersion", label.modelVersion());
        n.put("createdAt", label.createdAt().toString());
        return write(n);
    }

    public String explanation(List<Explanation> explanation) {
        ArrayNode a = mapper.createArrayNode();
        for (Explanation e : explanation) {
            a.addObject()
                    .put("feature", e.feature())
                    .put("value", e.value())
                    .put("baseline", e.baseline())
                    .put("zScore", e.zScore());
        }
        return write(a);
    }

    public List<Explanation> explanation(String json) {
        try {
            return List.of(mapper.readValue(json, Explanation[].class));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("stored explanation is not JSON", e);
        }
    }

    private static void subject(ObjectNode n, String serviceName, String instanceId) {
        n.putObject("subject").put("serviceName", serviceName).put("instanceId", instanceId);
    }

    private String write(Object node) {
        try {
            return mapper.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
