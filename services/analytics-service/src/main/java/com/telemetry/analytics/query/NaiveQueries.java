package com.telemetry.analytics.query;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Baseline B1 of spec 13.3, the naive query path: the same REST API, every query computed on the fly with
 * time_bucket over telemetry_event. Run against a database built by db/b1 (plain table with its primary key
 * only: no hypertable chunks, no secondary index, no compression, no continuous aggregate) and without the
 * response cache. Bucket boundaries and averages are the same as {@link OptimisedQueries}, so both modes give
 * the same answers (checked by the integration test).
 */
public class NaiveQueries extends JdbcQueries {

    public NaiveQueries(JdbcTemplate jdbc, MeterRegistry registry) {
        super(jdbc, registry, "naive");
    }

    private static String max(AggregateMetric metric) {
        return metric.hasMax() ? "max(" + metric.rawExpression() + ")::double precision" : "NULL::double precision";
    }

    @Override
    public List<Bucket> serviceSeries(String service, AggregateMetric metric, Instant from, Instant to, Granularity g) {
        String sql = "SELECT time_bucket(?::interval, event_time) AS b, avg(" + metric.rawExpression()
                + ")::double precision, " + max(metric) + ", count(*) FROM telemetry_event"
                + " WHERE service_name = ? AND event_time >= ? AND event_time < ? GROUP BY b ORDER BY b";
        return timed(
                "service_series_" + g.label(),
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new Bucket(instant(rs, 1), rs.getDouble(2), nullableDouble(rs, 3), rs.getLong(4)),
                        g.interval(),
                        service,
                        ts(floor(from, g)),
                        ts(ceil(to, g))));
    }

    @Override
    public List<Point> instanceMinutes(String instanceId, AggregateMetric metric, Instant from, Instant to) {
        String sql = "SELECT time_bucket('1 minute', event_time) AS b, avg(" + metric.rawExpression()
                + ")::double precision, " + max(metric) + ", count(*), max(anomaly_prob), bool_or(is_anomaly)"
                + " FROM telemetry_event WHERE instance_id = ? AND event_time >= ? AND event_time < ?"
                + " GROUP BY b ORDER BY b";
        return timed(
                "instance_series_1m",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new Point(
                                instant(rs, 1),
                                rs.getDouble(2),
                                nullableDouble(rs, 3),
                                rs.getLong(4),
                                rs.getDouble(5),
                                rs.getBoolean(6)),
                        instanceId,
                        ts(floor(from, Granularity.MINUTE)),
                        ts(ceil(to, Granularity.MINUTE))));
    }

    @Override
    public List<AnomalyCount> anomalyCounts(Instant from, Instant to, String service, Granularity g) {
        List<Object> args = new ArrayList<>(List.of(g.interval(), ts(floor(from, g)), ts(ceil(to, g))));
        String filter = "";
        if (service != null) {
            filter = " AND service_name = ?";
            args.add(service);
        }
        String sql = "SELECT time_bucket(?::interval, event_time) AS b, count(*) FILTER (WHERE is_anomaly), count(*)"
                + " FROM telemetry_event WHERE event_time >= ? AND event_time < ?" + filter
                + " GROUP BY b ORDER BY b";
        return timed(
                "q5_anomaly_counts",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new AnomalyCount(instant(rs, 1), rs.getLong(2), rs.getLong(3)),
                        args.toArray()));
    }

    @Override
    public List<TopEntry> top(AggregateMetric metric, Instant from, Instant to, int n) {
        if (!metric.hasMax()) {
            throw new IllegalArgumentException(metric.apiName() + " has no maximum in the aggregates");
        }
        String sql = "SELECT instance_id, service_name, max(" + metric.rawExpression() + ")::double precision AS m"
                + " FROM telemetry_event WHERE event_time >= ? AND event_time < ?"
                + " GROUP BY instance_id, service_name ORDER BY m DESC, instance_id LIMIT ?";
        return timed(
                "q6_top",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new TopEntry(rs.getString(1), rs.getString(2), rs.getDouble(3)),
                        ts(floor(from, Granularity.MINUTE)),
                        ts(ceil(to, Granularity.MINUTE)),
                        n));
    }

    @Override
    public Totals totals(Instant from, Instant to) {
        String sql = "SELECT count(*), count(*) FILTER (WHERE is_anomaly), count(DISTINCT service_name),"
                + " count(DISTINCT instance_id) FROM telemetry_event WHERE event_time >= ? AND event_time < ?";
        return timed("summary", () -> {
            Instant start = floor(from, Granularity.MINUTE);
            long[] row = jdbc.queryForObject(
                    sql,
                    (rs, i) -> new long[] {rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)},
                    ts(start),
                    ts(ceil(to, Granularity.MINUTE)));
            return new Totals(row[0], row[1], row[2], row[3], activeModel(start, to));
        });
    }
}
