package com.telemetry.alerting.adapters.in.web;

import com.telemetry.alerting.application.port.AlertQueries;
import com.telemetry.alerting.application.query.TimelineEntryView;
import com.telemetry.alerting.domain.InvalidCommandException;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * GET /api/v1/alerts/stream (FR-ALR-07): Server-Sent Events, one event per timeline entry, {@code id} = timelineId.
 *
 * <p>The database is the source: every 250 ms the stream reads the entries after the last one it sent and sends them
 * to every connection, in id order. A client that reconnects with {@code Last-Event-ID} first gets the entries it
 * missed, read from the database, so a dropped connection loses nothing. Ids come from a sequence, so a transaction
 * that took a smaller id may commit after a larger one: when an id is missing, the stream waits up to 2 s for it
 * before going on (a missing id that never comes is a rolled-back transaction). A comment line every 15 s keeps idle
 * connections open; at most 200 connections, more get 429.
 */
@RestController
public class AlertStream {

    private static final Logger log = LoggerFactory.getLogger(AlertStream.class);
    static final int READ_BATCH = 500;

    /** Too many open streams (HTTP 429). */
    public static class TooManyStreamsException extends RuntimeException {
        TooManyStreamsException(int max) {
            super("at most " + max + " alert streams per instance");
        }
    }

    private final AlertQueries queries;
    private final Clock clock;
    private final int maxConnections;
    private final Duration gapWait;
    private final Duration heartbeat;

    private final Object lock = new Object();
    private final Set<SseEmitter> emitters = new LinkedHashSet<>();
    private long horizon = -1; // last timeline id sent (or skipped); -1 = not read yet
    private long gapAt = -1;
    private Instant gapSince;
    private Instant lastHeartbeat;

    public AlertStream(
            AlertQueries queries,
            Clock clock,
            @Value("${alerting.sse.max-connections}") int maxConnections,
            @Value("${alerting.sse.gap-wait}") Duration gapWait,
            @Value("${alerting.sse.heartbeat}") Duration heartbeat,
            MeterRegistry registry) {
        this.queries = queries;
        this.clock = clock;
        this.maxConnections = maxConnections;
        this.gapWait = gapWait;
        this.heartbeat = heartbeat;
        this.lastHeartbeat = clock.instant();
        Gauge.builder("alerting_sse_connections", this, s -> s.connections()).register(registry);
    }

    @GetMapping(path = "/api/v1/alerts/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(@RequestHeader(name = "Last-Event-ID", required = false) String lastEventId) {
        Long resumeAfter = parse(lastEventId);
        SseEmitter emitter = new SseEmitter(0L); // no timeout: the client closes, or a send fails
        synchronized (lock) {
            if (emitters.size() >= maxConnections) {
                throw new TooManyStreamsException(maxConnections);
            }
            ensureHorizon();
            if (resumeAfter != null && resumeAfter < horizon && !replay(emitter, resumeAfter)) {
                return emitter;
            }
            emitters.add(emitter);
        }
        emitter.onCompletion(() -> remove(emitter));
        emitter.onTimeout(() -> remove(emitter));
        emitter.onError(e -> remove(emitter));
        return emitter;
    }

    /** Sends the new timeline entries to every connection; sends the heartbeat when it is due. */
    @Scheduled(fixedDelayString = "${alerting.sse.poll-interval-ms}")
    public void tick() {
        synchronized (lock) {
            try {
                ensureHorizon();
                advance();
            } catch (RuntimeException e) {
                log.warn("alert stream cannot read the timeline: {}", e.toString());
            }
            Instant now = clock.instant();
            if (Duration.between(lastHeartbeat, now).compareTo(heartbeat) >= 0) {
                lastHeartbeat = now;
                for (SseEmitter emitter : List.copyOf(emitters)) {
                    try {
                        emitter.send(SseEmitter.event().comment("heartbeat"));
                    } catch (IOException | IllegalStateException e) {
                        drop(emitter, e);
                    }
                }
            }
        }
    }

    int connections() {
        synchronized (lock) {
            return emitters.size();
        }
    }

    long horizon() {
        synchronized (lock) {
            return horizon;
        }
    }

    private void advance() {
        Instant now = clock.instant();
        for (TimelineEntryView entry : queries.timelineAfter(horizon, READ_BATCH)) {
            long expected = horizon + 1;
            if (entry.timelineId() != expected) {
                if (gapAt != expected) {
                    gapAt = expected; // first time this id is missing: wait for its transaction to commit
                    gapSince = now;
                    return;
                }
                if (Duration.between(gapSince, now).compareTo(gapWait) < 0) {
                    return;
                }
                log.debug("timeline ids {}..{} skipped after {}", expected, entry.timelineId() - 1, gapWait);
            }
            gapAt = -1;
            for (SseEmitter emitter : List.copyOf(emitters)) {
                try {
                    send(emitter, entry);
                } catch (IOException | IllegalStateException e) {
                    drop(emitter, e);
                }
            }
            horizon = entry.timelineId();
        }
    }

    /** Sends the stored entries in (after, horizon]; false if the connection failed meanwhile. */
    private boolean replay(SseEmitter emitter, long after) {
        long position = after;
        try {
            while (position < horizon) {
                List<TimelineEntryView> rows = queries.timelineAfter(position, READ_BATCH);
                List<TimelineEntryView> due = new ArrayList<>();
                for (TimelineEntryView row : rows) {
                    if (row.timelineId() > horizon) {
                        break;
                    }
                    due.add(row);
                }
                if (due.isEmpty()) {
                    break;
                }
                for (TimelineEntryView row : due) {
                    send(emitter, row);
                    position = row.timelineId();
                }
            }
            return true;
        } catch (IOException | IllegalStateException e) {
            emitter.completeWithError(e);
            return false;
        }
    }

    private void ensureHorizon() {
        if (horizon < 0) {
            horizon = queries.lastTimelineId();
        }
    }

    private static void send(SseEmitter emitter, TimelineEntryView entry) throws IOException {
        emitter.send(SseEmitter.event()
                .id(Long.toString(entry.timelineId()))
                .name("alert")
                .data(entry.record(), MediaType.APPLICATION_JSON));
    }

    private void drop(SseEmitter emitter, Exception e) {
        emitters.remove(emitter);
        try {
            emitter.completeWithError(e);
        } catch (RuntimeException ignored) {
            // already completed
        }
    }

    private void remove(SseEmitter emitter) {
        synchronized (lock) {
            emitters.remove(emitter);
        }
    }

    private static Long parse(String lastEventId) {
        if (lastEventId == null || lastEventId.isBlank()) {
            return null;
        }
        if (!lastEventId.matches("[0-9]{1,18}")) {
            throw new InvalidCommandException("Last-Event-ID must be a timeline id");
        }
        return Long.parseLong(lastEventId);
    }
}
