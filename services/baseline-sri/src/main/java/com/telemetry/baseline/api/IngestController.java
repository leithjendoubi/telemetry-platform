package com.telemetry.baseline.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.telemetry.baseline.auth.AgentStore;
import com.telemetry.baseline.auth.AgentStore.Agent;
import com.telemetry.baseline.config.BaselineProperties;
import com.telemetry.baseline.detection.DetectionClient;
import com.telemetry.baseline.detection.DetectionClient.Scored;
import com.telemetry.baseline.store.EventStore;
import com.telemetry.validation.BatchValidator;
import com.telemetry.validation.ValidationOutcome;
import com.telemetry.validation.ValidationOutcome.AcceptedEvent;
import com.telemetry.validation.ValidationOutcome.Checked;
import com.telemetry.validation.ValidationOutcome.EnvelopeInvalid;
import com.telemetry.validation.ValidationOutcome.Rejection;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/**
 * POST /api/v1/telemetry/ingest of baseline B0 (spec 13.3), same contract and same rejection rules as the gateway
 * (spec 8.1), but everything happens synchronously on one of Tomcat's 200 platform threads:
 * authenticate (JDBC) -> validate (shared module) -> POST /v1/predict and wait -> INSERT and commit -> 200.
 * Status codes follow the gateway: 401 missing or unknown key, 403 revoked or other agent, 400 broken JSON or
 * envelope, 413 too large, 503 when the database or the detection service fails. Success is 200 (the work is done),
 * where the gateway answers 202 (accepted for asynchronous processing). No rate limits, no gzip: B0 is the plain
 * reference, not a second gateway.
 */
@RestController
public class IngestController {

    private static final Logger log = LoggerFactory.getLogger(IngestController.class);

    /** The 200 body: the gateway's 202 body (spec 8.1). */
    public record IngestResponse(String batchId, int accepted, int rejected, List<Rejection> rejections) {}

    private final AgentStore agents;
    private final BatchValidator validator;
    private final DetectionClient detection;
    private final EventStore store;
    private final BaselineProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;

    public IngestController(
            AgentStore agents,
            BatchValidator validator,
            DetectionClient detection,
            EventStore store,
            BaselineProperties props,
            ObjectMapper mapper,
            Clock clock) {
        this.agents = agents;
        this.validator = validator;
        this.detection = detection;
        this.store = store;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
    }

    @PostMapping("/api/v1/telemetry/ingest")
    public ResponseEntity<Object> ingest(
            @RequestHeader(name = "X-API-Key", required = false) String apiKey, HttpServletRequest request)
            throws IOException {
        Instant receivedAt = clock.instant();
        if (apiKey == null || apiKey.isBlank()) {
            return problem(HttpStatus.UNAUTHORIZED, "Missing X-API-Key header");
        }
        Optional<Agent> found;
        try {
            found = agents.byApiKey(apiKey);
        } catch (RuntimeException e) {
            log.warn("agent registry unavailable, answering 503: {}", e.toString());
            return problem(HttpStatus.SERVICE_UNAVAILABLE, "Agent registry unavailable, retry later");
        }
        if (found.isEmpty()) {
            return problem(HttpStatus.UNAUTHORIZED, "Unknown API key");
        }
        Agent agent = found.get();
        if (!agent.active()) {
            return problem(HttpStatus.FORBIDDEN, "API key revoked");
        }
        if (request.getContentLengthLong() > props.maxBodyBytes()) {
            return tooLarge();
        }
        byte[] body = readAtMost(request.getInputStream(), props.maxBodyBytes() + 1);
        if (body.length > props.maxBodyBytes()) {
            return tooLarge();
        }

        JsonNode batch;
        try {
            batch = mapper.readTree(body);
        } catch (JsonProcessingException e) {
            return problem(HttpStatus.BAD_REQUEST, "Malformed JSON: " + e.getOriginalMessage());
        }
        if (batch == null || batch.isMissingNode()) {
            return problem(HttpStatus.BAD_REQUEST, "Empty request body");
        }
        if (batch.path("events").isArray() && batch.get("events").size() > props.maxEvents()) {
            return problem(HttpStatus.PAYLOAD_TOO_LARGE, "A batch holds at most " + props.maxEvents() + " events");
        }
        ValidationOutcome outcome = validator.validate(batch, agent.allowedServices());
        if (outcome instanceof EnvelopeInvalid invalid) {
            ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                    HttpStatus.BAD_REQUEST, "The batch envelope does not match schema 1.0");
            pd.setProperty("errors", invalid.errors());
            return respond(pd);
        }
        if (!batch.get("agent").get("agentId").asText().equals(agent.agentId())) {
            return problem(HttpStatus.FORBIDDEN, "agent.agentId does not match the API key");
        }

        Checked checked = (Checked) outcome;
        List<ObjectNode> accepted =
                checked.accepted().stream().map(AcceptedEvent::event).toList();
        if (!accepted.isEmpty()) {
            try {
                List<Scored> scored = detection.predict(accepted);
                store.insert(accepted, scored, receivedAt);
            } catch (RuntimeException e) {
                log.warn("batch of {}: scoring or storing failed, answering 503: {}", agent.agentId(), e.toString());
                return problem(HttpStatus.SERVICE_UNAVAILABLE, "Scoring or storage unavailable, retry later");
            }
        }
        return ResponseEntity.ok(new IngestResponse(
                batch.get("batchId").asText(),
                accepted.size(),
                checked.rejections().size(),
                checked.rejections()));
    }

    private static byte[] readAtMost(InputStream in, int limit) throws IOException {
        return in.readNBytes(limit);
    }

    private ResponseEntity<Object> tooLarge() {
        return problem(HttpStatus.PAYLOAD_TOO_LARGE, "Request body larger than " + props.maxBodyBytes() + " bytes");
    }

    private static ResponseEntity<Object> problem(HttpStatus status, String detail) {
        return respond(ProblemDetail.forStatusAndDetail(status, detail));
    }

    private static ResponseEntity<Object> respond(ProblemDetail pd) {
        return ResponseEntity.status(pd.getStatus())
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(pd);
    }
}
