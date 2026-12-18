package com.telemetry.analytics.query;

import com.telemetry.analytics.query.Queries.AnomalyCount;
import com.telemetry.analytics.query.Queries.AnomalyEvent;
import com.telemetry.analytics.query.Queries.Bucket;
import com.telemetry.analytics.query.Queries.Point;
import com.telemetry.analytics.query.Queries.Position;
import com.telemetry.analytics.query.Queries.ServiceHealth;
import com.telemetry.analytics.query.Queries.TopEntry;
import com.telemetry.analytics.query.Queries.Totals;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.ErrorResponseException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Query API v1 (spec 8.2, FR-ANA-03; contract libs/telemetry-contracts/openapi/analytics-api.yaml 1.0.0). Checks
 * the parameters, chooses the granularity, and leaves the SQL to {@link Queries} (optimised or naive B1).
 */
@RestController
@RequestMapping("/api/v1/analytics")
public class QueryController {

    private static final Logger log = LoggerFactory.getLogger(QueryController.class);
    private static final Pattern IDENTIFIER = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$");
    private static final Map<String, Duration> WINDOWS = Map.of(
            "5m", Duration.ofMinutes(5),
            "15m", Duration.ofMinutes(15),
            "1h", Duration.ofHours(1),
            "6h", Duration.ofHours(6),
            "24h", Duration.ofHours(24),
            "7d", Duration.ofDays(7));
    private static final List<Granularity> SERVICE_GRANULARITIES =
            List.of(Granularity.MINUTE, Granularity.FIVE_MINUTES, Granularity.HOUR);
    /** Spec 9.1 SLO breach: p95 above 1,000 ms or more than 5 % errors. */
    private static final double DEGRADED_LATENCY_MS = 1000.0;

    private static final double DEGRADED_ERROR_PCT = 5.0;
    private static final Duration FLEET_WINDOW = Duration.ofMinutes(5);
    private static final Duration STALE_AFTER = Duration.ofSeconds(60);

    private final Queries queries;
    private final Clock clock;
    private final int maxPoints;
    private final Duration maxWindow;

    public QueryController(
            Queries queries,
            Clock analyticsClock,
            @Value("${analytics.max-points}") int maxPoints,
            @Value("${analytics.max-window}") Duration maxWindow) {
        this.queries = queries;
        this.clock = analyticsClock;
        this.maxPoints = maxPoints;
        this.maxWindow = maxWindow;
    }

    // ------------------------------------------------------------------------------------------ responses

    public record Summary(
            String window,
            Instant from,
            Instant to,
            long events,
            double eventsPerMinute,
            long anomalies,
            double anomalyRate,
            long services,
            long instances,
            String activeModel) {}

    public record ServiceEntry(
            String service,
            long instances,
            long samples,
            Instant lastSeen,
            double cpuAvg,
            double latencyP95Max,
            double errorRateAvg,
            long anomalies,
            String health) {}

    public record FleetOverview(Instant from, Instant to, List<ServiceEntry> services) {}

    public record ServiceSeries(
            String service, String metric, Instant from, Instant to, Granularity granularity, List<Bucket> points) {}

    public record Series(
            String instanceId,
            String metric,
            Instant from,
            Instant to,
            Granularity granularity,
            boolean truncated,
            String nextCursor,
            List<Point> points) {}

    public record AnomalyFeed(List<AnomalyEvent> items, String nextCursor) {}

    public record AnomalyCounts(Granularity bucket, List<AnomalyCount> counts) {}

    public record TopInstances(String metric, String window, List<TopEntry> instances) {}

    // ------------------------------------------------------------------------------------------ endpoints

    @GetMapping("/summary")
    public Summary summary(@RequestParam(defaultValue = "5m") String window) {
        Instant to = clock.instant();
        Instant from = to.minus(window(window));
        Totals t = queries.totals(from, to);
        Instant start = from.truncatedTo(ChronoUnit.MINUTES); // the totals count whole minutes
        double minutes = Duration.between(start, to).toMillis() / 60_000.0;
        return new Summary(
                window,
                start,
                to,
                t.events(),
                t.events() / minutes,
                t.anomalies(),
                t.events() == 0 ? 0.0 : (double) t.anomalies() / t.events(),
                t.services(),
                t.instances(),
                t.activeModel());
    }

    /** Q1. */
    @GetMapping("/services")
    public FleetOverview services() {
        Instant to = clock.instant();
        Instant from = to.minus(FLEET_WINDOW);
        List<ServiceEntry> entries = queries.fleet(from, to).stream()
                .map(h -> new ServiceEntry(
                        h.service(),
                        h.instances(),
                        h.samples(),
                        h.lastSeen(),
                        h.cpuAvg(),
                        h.latencyP95Max(),
                        h.errorRateAvg(),
                        h.anomalies(),
                        health(h, to)))
                .toList();
        return new FleetOverview(from, to, entries);
    }

    static String health(ServiceHealth h, Instant to) {
        if (h.anomalies() > 0) {
            return "ANOMALOUS";
        }
        if (h.latencyP95Max() > DEGRADED_LATENCY_MS || h.errorRateAvg() > DEGRADED_ERROR_PCT) {
            return "DEGRADED";
        }
        if (h.lastSeen().isBefore(to.minus(STALE_AFTER))) {
            return "STALE";
        }
        return "OK";
    }

    /** Q2, Q3, Q7. */
    @GetMapping("/services/{service}/series")
    public ServiceSeries serviceSeries(
            @PathVariable String service,
            @RequestParam String metric,
            @RequestParam String from,
            @RequestParam String to,
            @RequestParam(defaultValue = "auto") String granularity,
            @RequestParam(required = false) Integer maxPoints) {
        identifier("service", service);
        AggregateMetric m = AggregateMetric.fromApiName(metric)
                .orElseThrow(() -> badRequest("unknown metric '" + metric + "'; allowed: "
                        + List.of(AggregateMetric.values()).stream()
                                .map(AggregateMetric::apiName)
                                .toList()));
        Instant start = instant("from", from);
        Instant end = instant("to", to);
        window(start, end);
        int limit = maxPoints(maxPoints);
        Granularity g = choose(granularity, start, end, limit, SERVICE_GRANULARITIES);
        return new ServiceSeries(service, metric, start, end, g, queries.serviceSeries(service, m, start, end, g));
    }

    /** Q4. */
    @GetMapping("/instances/{instanceId}/series")
    public Series instanceSeries(
            @PathVariable String instanceId,
            @RequestParam String metric,
            @RequestParam String from,
            @RequestParam String to,
            @RequestParam(defaultValue = "auto") String granularity,
            @RequestParam(required = false) Integer maxPoints,
            @RequestParam(required = false) String cursor) {
        identifier("instanceId", instanceId);
        String column = SeriesColumns.METRIC_COLUMNS.get(metric);
        if (column == null) {
            throw badRequest("unknown metric '" + metric + "'; allowed: "
                    + SeriesColumns.METRIC_COLUMNS.keySet().stream().sorted().toList());
        }
        Instant start = instant("from", from);
        Instant end = instant("to", to);
        window(start, end);
        int limit = maxPoints(maxPoints);
        Optional<AggregateMetric> aggregate = AggregateMetric.forIngestMetric(metric);
        Granularity g;
        Optional<Granularity> requested = parseGranularity(granularity, List.of(Granularity.RAW, Granularity.MINUTE));
        if (requested.isPresent()) {
            g = requested.get();
            if (g == Granularity.MINUTE) {
                if (aggregate.isEmpty()) {
                    throw badRequest("metric '" + metric + "' has no 1-minute aggregate; use granularity raw");
                }
                tooFine(g, start, end, limit);
            }
        } else if (Granularity.RAW.points(start, end) <= limit || aggregate.isEmpty()) {
            g = Granularity.RAW; // a long raw-only series is truncated; follow nextCursor
        } else {
            g = Granularity.MINUTE;
            tooFine(g, start, end, limit);
        }
        if (g == Granularity.MINUTE) {
            if (cursor != null) {
                throw badRequest("'cursor' continues raw series only");
            }
            return new Series(
                    instanceId,
                    metric,
                    start,
                    end,
                    g,
                    false,
                    null,
                    queries.instanceMinutes(instanceId, aggregate.get(), start, end));
        }
        Instant after = cursor == null ? null : decodeTimeCursor(cursor);
        // one extra row tells whether there is more than the limit
        List<Point> points = queries.instanceRaw(instanceId, column, start, end, after, limit + 1);
        boolean truncated = points.size() > limit;
        List<Point> page = truncated ? points.subList(0, limit) : points;
        String next = truncated ? encodeTimeCursor(page.get(page.size() - 1).time()) : null;
        return new Series(instanceId, metric, start, end, g, truncated, next, page);
    }

    /** Q5 (with bucket) and the anomaly feed. */
    @GetMapping("/anomalies")
    public Object anomalies(
            @RequestParam String from,
            @RequestParam String to,
            @RequestParam(required = false) String service,
            @RequestParam(required = false) String bucket,
            @RequestParam(defaultValue = "100") int limit,
            @RequestParam(required = false) String cursor) {
        Instant start = instant("from", from);
        Instant end = instant("to", to);
        window(start, end);
        if (service != null) {
            identifier("service", service);
        }
        if (bucket != null) {
            if (cursor != null) {
                throw badRequest("'cursor' pages the feed, not the counts");
            }
            Granularity g = parseGranularity(bucket, SERVICE_GRANULARITIES)
                    .orElseThrow(() -> badRequest("'bucket' must be one of 1m, 5m, 1h"));
            tooFine(g, start, end, maxPoints);
            return new AnomalyCounts(g, queries.anomalyCounts(start, end, service, g));
        }
        if (limit < 1 || limit > 500) {
            throw badRequest("'limit' must be between 1 and 500");
        }
        Position before = cursor == null ? null : decodeFeedCursor(cursor);
        List<AnomalyEvent> rows = queries.anomalyFeed(start, end, service, before, limit + 1);
        boolean more = rows.size() > limit;
        List<AnomalyEvent> page = more ? rows.subList(0, limit) : rows;
        String next = more ? encodeFeedCursor(page.get(page.size() - 1)) : null;
        return new AnomalyFeed(page, next);
    }

    /** Q6. */
    @GetMapping("/top")
    public TopInstances top(
            @RequestParam String metric,
            @RequestParam(defaultValue = "10") int n,
            @RequestParam(defaultValue = "24h") String window) {
        AggregateMetric m = AggregateMetric.fromApiName(metric)
                .filter(AggregateMetric::hasMax)
                .orElseThrow(() -> badRequest("'metric' must be cpuUsagePercent or httpLatencyP95Ms"));
        if (n < 1 || n > 50) {
            throw badRequest("'n' must be between 1 and 50");
        }
        Instant to = clock.instant();
        return new TopInstances(metric, window, queries.top(m, to.minus(window(window)), to, n));
    }

    /** Spec 6.8: when TimescaleDB is down, queries fail with 503. */
    @ExceptionHandler(DataAccessException.class)
    ProblemDetail databaseUnavailable(DataAccessException e) {
        log.warn("query failed: {}", e.getMostSpecificCause().toString());
        return ProblemDetail.forStatusAndDetail(
                HttpStatus.SERVICE_UNAVAILABLE, "The database is unavailable, retry later");
    }

    // ------------------------------------------------------------------------------------------ checks

    private Granularity choose(String label, Instant from, Instant to, int limit, List<Granularity> allowed) {
        Optional<Granularity> requested = parseGranularity(label, allowed);
        if (requested.isPresent()) {
            tooFine(requested.get(), from, to, limit);
            return requested.get();
        }
        return Granularity.auto(from, to, limit, allowed)
                .orElseThrow(() -> badRequest("the window needs more than " + limit + " points even at 1h"));
    }

    private static Optional<Granularity> parseGranularity(String label, List<Granularity> allowed) {
        Optional<Granularity> g;
        try {
            g = Granularity.parse(label);
        } catch (IllegalArgumentException e) {
            throw badRequest("unknown granularity '" + label + "'");
        }
        if (g.isPresent() && !allowed.contains(g.get())) {
            throw badRequest("granularity '" + label + "' is not offered here; allowed: auto, "
                    + allowed.stream().map(Granularity::label).toList());
        }
        return g;
    }

    private static void tooFine(Granularity g, Instant from, Instant to, int limit) {
        long points = g.points(from, to);
        if (points > limit) {
            throw badRequest("granularity " + g.label() + " gives " + points + " points, more than " + limit);
        }
    }

    private int maxPoints(Integer requested) {
        if (requested == null) {
            return maxPoints;
        }
        if (requested < 10 || requested > maxPoints) {
            throw badRequest("'maxPoints' must be between 10 and " + maxPoints);
        }
        return requested;
    }

    private void window(Instant from, Instant to) {
        if (!to.isAfter(from)) {
            throw badRequest("'to' must be after 'from'");
        }
        if (Duration.between(from, to).compareTo(maxWindow) > 0) {
            throw badRequest("the window may be at most " + maxWindow);
        }
    }

    private static Duration window(String label) {
        Duration d = WINDOWS.get(label);
        if (d == null) {
            throw badRequest("'window' must be one of "
                    + WINDOWS.keySet().stream().sorted().toList());
        }
        return d;
    }

    private static void identifier(String name, String value) {
        if (!IDENTIFIER.matcher(value).matches()) {
            throw badRequest(name + " does not match the identifier pattern");
        }
    }

    private static Instant instant(String name, String value) {
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException e) {
            throw badRequest("'" + name + "' must be an RFC 3339 date-time, e.g. 2026-10-14T12:00:00Z");
        }
    }

    // ------------------------------------------------------------------------------------------ cursors

    static String encodeTimeCursor(Instant time) {
        return encode(Long.toString(micros(time)));
    }

    static Instant decodeTimeCursor(String cursor) {
        try {
            return fromMicros(Long.parseLong(decode(cursor)));
        } catch (IllegalArgumentException e) {
            throw badRequest("'cursor' is not a cursor of this series");
        }
    }

    static String encodeFeedCursor(AnomalyEvent last) {
        return encode(micros(last.time()) + ":" + last.eventId());
    }

    static Position decodeFeedCursor(String cursor) {
        try {
            String[] parts = decode(cursor).split(":", 2);
            if (parts.length != 2) {
                throw new IllegalArgumentException("two parts expected");
            }
            return new Position(
                    fromMicros(Long.parseLong(parts[0])),
                    UUID.fromString(parts[1]).toString());
        } catch (IllegalArgumentException e) {
            throw badRequest("'cursor' is not a cursor of this feed");
        }
    }

    private static long micros(Instant t) {
        return ChronoUnit.MICROS.between(Instant.EPOCH, t);
    }

    private static Instant fromMicros(long micros) {
        return Instant.EPOCH.plus(micros, ChronoUnit.MICROS);
    }

    private static String encode(String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String cursor) {
        return new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
    }

    private static ErrorResponseException badRequest(String detail) {
        return new ErrorResponseException(
                HttpStatus.BAD_REQUEST, ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, detail), null);
    }
}
