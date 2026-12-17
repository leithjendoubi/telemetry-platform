package com.telemetry.alerting.adapters.out.webhook;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Delivers queued webhook notifications (FR-ALR-06): POST the JSON body, 2xx = sent. Otherwise retry with exponential
 * backoff, 1 s doubling up to 5 min, and give up after 10 attempts (recorded, with the last error).
 */
public class WebhookSender {

    private static final Logger log = LoggerFactory.getLogger(WebhookSender.class);
    static final int MAX_ATTEMPTS = 10;
    static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);
    static final Duration MAX_BACKOFF = Duration.ofMinutes(5);

    private record Due(long id, UUID alertId, String payload, int attempts) {}

    private final JdbcTemplate jdbc;
    private final HttpClient http;
    private final URI url;
    private final Clock clock;
    private final Duration timeout;
    private final MeterRegistry registry;

    public WebhookSender(
            JdbcTemplate jdbc, HttpClient http, URI url, Clock clock, Duration timeout, MeterRegistry registry) {
        this.jdbc = jdbc;
        this.http = http;
        this.url = url;
        this.clock = clock;
        this.timeout = timeout;
        this.registry = registry;
    }

    /** Backoff after the {@code attempts}-th failed attempt: 1 s, 2 s, 4 s ... at most 5 min. */
    static Duration backoff(int attempts) {
        long seconds = FIRST_BACKOFF.toSeconds() << Math.min(attempts - 1, 20);
        return seconds >= MAX_BACKOFF.toSeconds() ? MAX_BACKOFF : Duration.ofSeconds(seconds);
    }

    @Scheduled(fixedDelayString = "${alerting.webhook.poll-interval-ms}")
    public void deliverDue() {
        List<Due> due;
        try {
            due = jdbc.query(
                    "select id, alert_id, payload::text as payload, attempts from notification"
                            + " where sent_at is null and gave_up_at is null and next_attempt_at <= ?"
                            + " order by next_attempt_at limit 20",
                    (rs, i) -> new Due(
                            rs.getLong("id"),
                            rs.getObject("alert_id", UUID.class),
                            rs.getString("payload"),
                            rs.getInt("attempts")),
                    utc(clock.instant()));
        } catch (RuntimeException e) {
            log.warn("cannot read due notifications: {}", e.toString());
            return;
        }
        for (Due d : due) {
            deliver(d);
        }
    }

    private void deliver(Due d) {
        String error;
        try {
            HttpResponse<Void> response = http.send(
                    HttpRequest.newBuilder(url)
                            .timeout(timeout)
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(d.payload()))
                            .build(),
                    HttpResponse.BodyHandlers.discarding());
            if (response.statusCode() / 100 == 2) {
                jdbc.update(
                        "update notification set sent_at = ?, attempts = attempts + 1, last_error = null where id = ?",
                        utc(clock.instant()),
                        d.id());
                count("sent");
                return;
            }
            error = "HTTP " + response.statusCode();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            error = e.getClass().getSimpleName() + ": " + e.getMessage();
        }
        int attempts = d.attempts() + 1;
        Instant now = clock.instant();
        if (attempts >= MAX_ATTEMPTS) {
            jdbc.update(
                    "update notification set attempts = ?, gave_up_at = ?, last_error = ? where id = ?",
                    attempts,
                    utc(now),
                    error,
                    d.id());
            count("gave_up");
            log.warn("webhook for alert {} given up after {} attempts: {}", d.alertId(), attempts, error);
        } else {
            jdbc.update(
                    "update notification set attempts = ?, next_attempt_at = ?, last_error = ? where id = ?",
                    attempts,
                    utc(now.plus(backoff(attempts))),
                    error,
                    d.id());
            count("failed");
            log.info("webhook for alert {} failed (attempt {}): {}", d.alertId(), attempts, error);
        }
    }

    private void count(String outcome) {
        Counter.builder("alerting_notifications_total")
                .tag("outcome", outcome)
                .register(registry)
                .increment();
    }

    private static OffsetDateTime utc(Instant t) {
        return OffsetDateTime.ofInstant(t, ZoneOffset.UTC);
    }
}
