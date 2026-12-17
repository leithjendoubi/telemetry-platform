package com.telemetry.alerting.adapters.in.web;

import com.telemetry.alerting.adapters.in.web.Json.SuppressionRequest;
import com.telemetry.alerting.adapters.in.web.Json.SuppressionRuleJson;
import com.telemetry.alerting.application.SuppressionService;
import com.telemetry.alerting.application.TimeSource;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.InvalidCommandException;
import com.telemetry.alerting.domain.Reason;
import com.telemetry.alerting.domain.SuppressionRule;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Suppression rules API (spec 8.2, FR-ALR-03, 04). */
@RestController
@RequestMapping("/api/v1/suppressions")
public class SuppressionController {

    private final SuppressionService service;
    private final TimeSource time;

    public SuppressionController(SuppressionService service, TimeSource time) {
        this.service = service;
        this.time = time;
    }

    @GetMapping
    public List<SuppressionRuleJson> list(@RequestParam(required = false) Boolean active) {
        Instant now = time.now();
        return service.list(active).stream()
                .map(r -> SuppressionRuleJson.of(r, now))
                .toList();
    }

    @PostMapping
    public ResponseEntity<SuppressionRuleJson> create(
            @RequestHeader(name = AlertController.ACTOR_HEADER, defaultValue = "anonymous") String actor,
            @RequestBody SuppressionRequest body) {
        if (body.ttlMinutes() == null) {
            throw new InvalidCommandException("ttlMinutes is required");
        }
        SuppressionRule rule = service.create(
                body.scopeType(),
                body.scopeValue(),
                Duration.ofMinutes(body.ttlMinutes()),
                new Reason(body.reason()),
                Actor.operator(actor));
        return ResponseEntity.created(URI.create("/api/v1/suppressions/" + rule.id()))
                .body(SuppressionRuleJson.of(rule, time.now()));
    }

    @DeleteMapping("/{ruleId}")
    public ResponseEntity<Void> end(
            @PathVariable UUID ruleId,
            @RequestHeader(name = AlertController.ACTOR_HEADER, defaultValue = "anonymous") String actor) {
        service.end(ruleId, Actor.operator(actor));
        return ResponseEntity.noContent().build();
    }
}
