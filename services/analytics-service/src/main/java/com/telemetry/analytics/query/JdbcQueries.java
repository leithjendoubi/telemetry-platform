package com.telemetry.analytics.query;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * SQL shared by both query modes: the statements whose text is the same in B1 and optimised (Q1, Q4 raw, the
 * anomaly feed). There the difference is the physical design only (hypertable chunks and secondary indexes, or
 * a plain table with its primary key), which is exactly what B1 measures.
 */
abstract class JdbcQueries implements Queries {

    protected final JdbcTemplate jdbc;
    private final MeterRegistry registry;
    private final String mode;

    JdbcQueries(JdbcTemplate jdbc, MeterRegistry registry, String mode) {
        this.jdbc = jdbc;
        this.registry = registry;
        this.mode = mode;
    }

    /** Spec 12.2 "query latency by named query": analytics_query_seconds{query, mode}. */
    protected <T> T timed(String query, Supplier<T> body) {
        return Timer.builder("analytics.query")
                .description("Database time of a named query")
                .tag("query", query)
                .tag("mode", mode)
                .register(registry)
                .record(body);
    }

    protected static Timestamp ts(Instant instant) {
        return Timestamp.from(instant);
    }

    protected static Instant instant(ResultSet rs, int column) throws SQLException {
        return rs.getTimestamp(column).toInstant();
    }

    protected static Double nullableDouble(ResultSet rs, int column) throws SQLException {
        double value = rs.getDouble(column);
        return rs.wasNull() ? null : value;
    }

    /** Start of the bucket holding {@code t}: series include the whole first bucket (same rule in both modes). */
    protected static Instant floor(Instant t, Granularity g) {
        long step = g.step().toMillis();
        return Instant.ofEpochMilli(Math.floorDiv(t.toEpochMilli(), step) * step);
    }

    /**
     * End of the bucket holding the instant just before {@code t}. An aggregate's last bucket that starts before
     * {@code to} covers rows up to its own end, so the naive path reads raw rows up to here to give equal answers.
     */
    protected static Instant ceil(Instant t, Granularity g) {
        long step = g.step().toMillis();
        return Instant.ofEpochMilli(Math.ceilDiv(t.toEpochMilli(), step) * step);
    }

    @Override
    public List<ServiceHealth> fleet(Instant from, Instant to) {
        String sql = "SELECT service_name, count(DISTINCT instance_id), count(*), max(event_time),"
                + " avg(cpu_usage_pct), max(http_p95_ms), avg(http_error_pct), count(*) FILTER (WHERE is_anomaly)"
                + " FROM telemetry_event WHERE event_time >= ? AND event_time < ?"
                + " GROUP BY service_name ORDER BY service_name";
        return timed(
                "q1_fleet",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new ServiceHealth(
                                rs.getString(1),
                                rs.getLong(2),
                                rs.getLong(3),
                                instant(rs, 4),
                                rs.getDouble(5),
                                rs.getDouble(6),
                                rs.getDouble(7),
                                rs.getLong(8)),
                        ts(from),
                        ts(to)));
    }

    @Override
    public List<Point> instanceRaw(
            String instanceId, String column, Instant from, Instant to, Instant after, int limit) {
        if (!SeriesColumns.isColumn(column)) {
            throw new IllegalArgumentException("unknown column " + column);
        }
        List<Object> args = new ArrayList<>(List.of(instanceId, ts(from), ts(to)));
        String cursor = "";
        if (after != null) {
            cursor = " AND event_time > ?";
            args.add(ts(after));
        }
        args.add(limit);
        String sql = "SELECT event_time, " + column + ", anomaly_prob, is_anomaly FROM telemetry_event"
                + " WHERE instance_id = ? AND event_time >= ? AND event_time < ?" + cursor
                + " ORDER BY event_time LIMIT ?";
        return timed(
                "q4_instance_raw",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new Point(
                                instant(rs, 1), rs.getDouble(2), null, null, rs.getDouble(3), rs.getBoolean(4)),
                        args.toArray()));
    }

    @Override
    public List<AnomalyEvent> anomalyFeed(Instant from, Instant to, String service, Position before, int limit) {
        List<Object> args = new ArrayList<>(List.of(ts(from), ts(to)));
        StringBuilder where = new StringBuilder("is_anomaly AND event_time >= ? AND event_time < ?");
        if (service != null) {
            where.append(" AND service_name = ?");
            args.add(service);
        }
        if (before != null) {
            where.append(" AND (event_time, event_id) < (?, ?)");
            args.add(ts(before.time()));
            args.add(UUID.fromString(before.eventId()));
        }
        args.add(limit);
        String sql = "SELECT event_id, instance_id, service_name, event_time, anomaly_prob, model_version"
                + " FROM telemetry_event WHERE " + where + " ORDER BY event_time DESC, event_id DESC LIMIT ?";
        return timed(
                "anomaly_feed",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new AnomalyEvent(
                                rs.getString(1),
                                rs.getString(2),
                                rs.getString(3),
                                instant(rs, 4),
                                rs.getDouble(5),
                                rs.getString(6)),
                        args.toArray()));
    }

    /** activeModel of the summary: the model of the newest scored row in the window. */
    protected String activeModel(Instant from, Instant to) {
        List<String> found = jdbc.queryForList(
                "SELECT model_version FROM telemetry_event WHERE event_time >= ? AND event_time < ?"
                        + " ORDER BY event_time DESC LIMIT 1",
                String.class,
                ts(from),
                ts(to));
        return found.isEmpty() ? null : found.get(0);
    }
}
