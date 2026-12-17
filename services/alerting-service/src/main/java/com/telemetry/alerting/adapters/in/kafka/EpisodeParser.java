package com.telemetry.alerting.adapters.in.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.PathType;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import com.telemetry.alerting.domain.EpisodeRecord;
import com.telemetry.alerting.domain.Explanation;
import com.telemetry.alerting.domain.Subject;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

/**
 * Turns one anomaly.episode.v1 value into an {@link EpisodeRecord}, after checking it against
 * libs/telemetry-contracts (anomaly-episode.1.0.json). Anything else is a {@link PoisonRecordException}. Thread-safe.
 */
public class EpisodeParser {

    public static final String SCHEMA_RESOURCE = "contracts/schemas/anomaly-episode.1.0.json";

    /** A record that can never be applied: it goes to the dead-letter topic. */
    public static class PoisonRecordException extends RuntimeException {
        public PoisonRecordException(String message) {
            super(message);
        }
    }

    private final ObjectMapper mapper;
    private final JsonSchema schema;

    public EpisodeParser(ObjectMapper mapper) {
        this.mapper = mapper;
        SchemaValidatorsConfig config = SchemaValidatorsConfig.builder()
                .formatAssertionsEnabled(true)
                .pathType(PathType.JSON_POINTER)
                .build();
        try (InputStream in = EpisodeParser.class.getClassLoader().getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException(SCHEMA_RESOURCE + " is not on the classpath (see pom.xml resources)");
            }
            this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                    .getSchema(in, config);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + SCHEMA_RESOURCE, e);
        }
        this.schema.initializeValidators();
    }

    public EpisodeRecord parse(byte[] value) {
        if (value == null || value.length == 0) {
            throw new PoisonRecordException("empty record value");
        }
        JsonNode e;
        try {
            e = mapper.readTree(value);
        } catch (IOException ex) {
            throw new PoisonRecordException("not JSON: " + ex.getMessage());
        }
        List<ValidationMessage> errors = schema.validate(e).stream()
                .sorted(Comparator.comparing(m -> m.getInstanceLocation().toString()))
                .toList();
        if (!errors.isEmpty()) {
            throw new PoisonRecordException(
                    "not an anomaly-episode 1.0 record: " + errors.get(0).getMessage());
        }
        try {
            JsonNode s = e.get("subject");
            List<Explanation> explanation = new ArrayList<>();
            for (JsonNode x : e.get("explanation")) {
                explanation.add(new Explanation(
                        x.get("feature").asText(),
                        x.get("value").asDouble(),
                        x.get("baseline").asDouble(),
                        x.get("zScore").asDouble()));
            }
            Instant openedAt = Instant.parse(e.get("openedAt").asText());
            Instant closedAt = e.get("closedAt").isNull()
                    ? null
                    : Instant.parse(e.get("closedAt").asText());
            Instant eventTime = Instant.parse(e.get("eventTime").asText());
            if (eventTime.isBefore(openedAt) || (closedAt != null && closedAt.isBefore(openedAt))) {
                throw new PoisonRecordException("episode times out of order");
            }
            return new EpisodeRecord(
                    UUID.fromString(e.get("episodeId").asText()),
                    EpisodeRecord.Type.valueOf(e.get("type").asText()),
                    new Subject(
                            s.get("serviceName").asText(), s.get("instanceId").asText()),
                    openedAt,
                    closedAt,
                    e.get("peakProbability").asDouble(),
                    explanation,
                    e.get("model").get("modelVersion").asText(),
                    UUID.fromString(e.get("triggerEventId").asText()),
                    eventTime,
                    Instant.parse(e.get("detectedAt").asText()));
        } catch (RuntimeException ex) {
            if (ex instanceof PoisonRecordException p) {
                throw p;
            }
            throw new PoisonRecordException("unusable field: " + ex.getMessage());
        }
    }
}
