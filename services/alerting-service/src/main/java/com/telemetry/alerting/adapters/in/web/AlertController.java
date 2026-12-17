package com.telemetry.alerting.adapters.in.web;

import com.telemetry.alerting.adapters.in.web.Json.AcknowledgeRequest;
import com.telemetry.alerting.adapters.in.web.Json.AlertDetailJson;
import com.telemetry.alerting.adapters.in.web.Json.AlertPageJson;
import com.telemetry.alerting.adapters.in.web.Json.OverrideRequest;
import com.telemetry.alerting.application.AlertNotFoundException;
import com.telemetry.alerting.application.AlertService;
import com.telemetry.alerting.application.port.AlertQueries;
import com.telemetry.alerting.application.query.AlertPage;
import com.telemetry.alerting.application.query.AlertView;
import com.telemetry.alerting.application.query.PageRequest;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.InvalidCommandException;
import com.telemetry.alerting.domain.Reason;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Alerts API (spec 8.2, FR-ALR-03, 07; libs/telemetry-contracts/openapi/alerting-api.yaml). No authentication until
 * week 15: the actor is the X-Actor header, recorded with role OPERATOR (ADR-0020).
 */
@RestController
@RequestMapping("/api/v1/alerts")
public class AlertController {

    static final String ACTOR_HEADER = "X-Actor";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

    private final AlertService service;
    private final AlertQueries queries;

    public AlertController(AlertService service, AlertQueries queries) {
        this.service = service;
        this.queries = queries;
    }

    @GetMapping
    public AlertPageJson list(
            @RequestParam(required = false) AlertState state,
            @RequestParam(required = false) String service,
            @RequestParam(required = false) String cursor,
            @RequestParam(defaultValue = "50") int limit) {
        if (limit < 1 || limit > 200) {
            throw new InvalidCommandException("limit must be 1 to 200");
        }
        if (service != null && !IDENTIFIER.matcher(service).matches()) {
            throw new InvalidCommandException("service is not a valid service name");
        }
        Cursor after = cursor == null ? null : Cursor.decode(cursor);
        AlertPage page = queries.page(new PageRequest(
                state, service, after == null ? null : after.raisedAt(), after == null ? null : after.id(), limit));
        String next = null;
        if (page.hasMore()) {
            AlertView last = page.items().get(page.items().size() - 1);
            next = new Cursor(last.raisedAt(), last.alertId()).encode();
        }
        return new AlertPageJson(page.items(), next);
    }

    @GetMapping("/{alertId}")
    public AlertDetailJson get(@PathVariable UUID alertId) {
        return detail(alertId);
    }

    @PostMapping("/{alertId}/acknowledge")
    public AlertDetailJson acknowledge(
            @PathVariable UUID alertId,
            @RequestHeader(name = ACTOR_HEADER, defaultValue = "anonymous") String actor,
            @RequestBody(required = false) AcknowledgeRequest body) {
        service.acknowledge(alertId, Actor.operator(actor), new Reason(body == null ? null : body.reason()));
        return detail(alertId);
    }

    @PostMapping("/{alertId}/override")
    public AlertDetailJson override(
            @PathVariable UUID alertId,
            @RequestHeader(name = ACTOR_HEADER, defaultValue = "anonymous") String actor,
            @RequestBody OverrideRequest body) {
        if (body.type() == null) {
            throw new InvalidCommandException("type must be FALSE_POSITIVE or CONFIRMED");
        }
        service.override(alertId, body.type(), Actor.operator(actor), new Reason(body.reason()));
        return detail(alertId);
    }

    private AlertDetailJson detail(UUID alertId) {
        return queries.detail(alertId)
                .map(AlertDetailJson::of)
                .orElseThrow(() -> new AlertNotFoundException("no alert " + alertId));
    }
}
