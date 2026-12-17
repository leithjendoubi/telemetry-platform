package com.telemetry.alerting.adapters.out.webhook;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.telemetry.alerting.application.port.Notifications;
import com.telemetry.alerting.domain.Alert;
import com.telemetry.alerting.domain.Explanation;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Locale;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * FR-ALR-06: queues one webhook notification per alert raised OPEN, in the transaction that raises the alert, so a
 * notification exists if and only if the alert does. {@link WebhookSender} delivers it. Does nothing when no webhook
 * URL is configured.
 */
public class WebhookNotifications implements Notifications {

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final boolean enabled;

    public WebhookNotifications(JdbcTemplate jdbc, ObjectMapper mapper, boolean enabled) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.enabled = enabled;
    }

    @Override
    public void alertRaised(Alert alert) {
        if (!enabled) {
            return;
        }
        OffsetDateTime now = OffsetDateTime.ofInstant(alert.raisedAt(), ZoneOffset.UTC);
        jdbc.update(
                "insert into notification (alert_id, payload, created_at, next_attempt_at) values (?, ?::jsonb, ?, ?)",
                alert.id(),
                payload(alert),
                now,
                now);
    }

    /** Slack-compatible body: {"text": ...} (FR-ALR-06). */
    String payload(Alert alert) {
        StringBuilder text = new StringBuilder()
                .append('[')
                .append(alert.severity())
                .append("] anomaly on ")
                .append(alert.subject().instanceId())
                .append(" (")
                .append(alert.subject().serviceName())
                .append("): peak probability ")
                .append(String.format(Locale.ROOT, "%.3f", alert.peakProbability()));
        if (!alert.explanation().isEmpty()) {
            text.append(", top metrics");
            for (Explanation e : alert.explanation()) {
                text.append(' ').append(e.feature()).append(String.format(Locale.ROOT, " (z %.1f)", e.zScore()));
            }
        }
        text.append(". Alert ").append(alert.id()).append(", opened ").append(alert.openedAt());
        try {
            return mapper.writeValueAsString(Map.of("text", text.toString()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
