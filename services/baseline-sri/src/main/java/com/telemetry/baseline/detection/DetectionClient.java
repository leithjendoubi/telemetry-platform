package com.telemetry.baseline.detection;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/**
 * Synchronous call of the detection service's POST /v1/predict (libs/telemetry-contracts/openapi/detection-api.yaml):
 * the request thread waits for the answer, which is what makes B0 the synchronous reference (spec 13.3).
 */
public class DetectionClient {

    /** One prediction of the answer, with the time the detection service scored the batch. */
    public record Scored(
            String eventId, double probability, boolean isAnomaly, String modelVersion, Instant scoredAt) {}

    private final RestClient http;
    private final ObjectMapper mapper;

    public DetectionClient(RestClient http, ObjectMapper mapper) {
        this.http = http;
        this.mapper = mapper;
    }

    private byte[] bytes(ObjectNode body) {
        try {
            return mapper.writeValueAsBytes(body);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("cannot serialise the predict request", e);
        }
    }

    /** Predictions in the order of {@code events}. Any failure (timeout, 4xx, 5xx) is thrown. */
    public List<Scored> predict(List<ObjectNode> events) {
        ObjectNode body = mapper.createObjectNode();
        ArrayNode array = body.putArray("events");
        events.forEach(array::add);
        JsonNode answer = http.post()
                .uri("/v1/predict")
                .contentType(MediaType.APPLICATION_JSON)
                .body(bytes(body)) // a byte[] body is sent with Content-Length, not chunked
                .retrieve()
                .body(JsonNode.class);
        if (answer == null
                || !answer.path("predictions").isArray()
                || answer.get("predictions").size() != events.size()) {
            throw new IllegalStateException("detection answered without one prediction per event");
        }
        Instant scoredAt = Instant.parse(answer.get("scoredAt").asText());
        return java.util.stream.StreamSupport.stream(answer.get("predictions").spliterator(), false)
                .map(p -> new Scored(
                        p.get("eventId").asText(),
                        p.at("/prediction/probability").asDouble(),
                        p.at("/prediction/isAnomaly").asBoolean(),
                        p.at("/prediction/modelVersion").asText(),
                        scoredAt))
                .toList();
    }
}
