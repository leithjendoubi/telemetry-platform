package com.telemetry.analytics.query;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The optimised query path (week 14): series, counts and top-N read the continuous aggregates of the V3
 * migration (real-time aggregation on, so the newest bucket includes rows not yet materialised); raw reads use
 * the hypertable's chunk exclusion and the secondary indexes of V1.
 */
public class OptimisedQueries extends JdbcQueries {

    /** Service aggregate per granularity (hierarchical: 1m -> 5m -> 1h). */
    private static final Map<Granularity, String> SERVICE_VIEW = Map.of(
            Granularity.MINUTE, "cagg_service_1m",
            Granularity.FIVE_MINUTES, "cagg_service_5m",
            Granularity.HOUR, "cagg_service_1h");

    public OptimisedQueries(JdbcTemplate jdbc, MeterRegistry registry) {
        super(jdbc, registry, "optimised");
    }

    private static String view(Granularity g) {
        String view = SERVICE_VIEW.get(g);
        if (view == null) {
            throw new IllegalArgumentException("no service aggregate at " + g.label());
        }
        return view;
    }

    @Override
    public List<Bucket> serviceSeries(String service, AggregateMetric metric, Instant from, Instant to, Granularity g) {
        String max = metric.hasMax() ? metric.maxColumn() : "NULL::double precision";
        String sql = "SELECT bucket, " + metric.sumColumn() + "::double precision / samples, " + max + ", samples"
                + " FROM " + view(g) + " WHERE service_name = ? AND bucket >= ? AND bucket < ? ORDER BY bucket";
        return timed(
                "service_series_" + g.label(),
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new Bucket(instant(rs, 1), rs.getDouble(2), nullableDouble(rs, 3), rs.getLong(4)),
                        service,
                        ts(floor(from, g)),
                        ts(to)));
    }

    @Override
    public List<Point> instanceMinutes(String instanceId, AggregateMetric metric, Instant from, Instant to) {
        String max = metric.hasMax() ? metric.maxColumn() : "NULL::double precision";
        String sql = "SELECT bucket, " + metric.sumColumn() + "::double precision / samples, " + max + ", samples,"
                + " anomaly_prob_max, anomaly_count > 0 FROM cagg_instance_1m"
                + " WHERE instance_id = ? AND bucket >= ? AND bucket < ? ORDER BY bucket";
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
                        ts(to)));
    }

    @Override
    public List<AnomalyCount> anomalyCounts(Instant from, Instant to, String service, Granularity g) {
        List<Object> args = new ArrayList<>(List.of(ts(floor(from, g)), ts(to)));
        String filter = "";
        if (service != null) {
            filter = " AND service_name = ?";
            args.add(service);
        }
        String sql = "SELECT bucket, sum(anomaly_count), sum(samples) FROM " + view(g)
                + " WHERE bucket >= ? AND bucket < ?" + filter + " GROUP BY bucket ORDER BY bucket";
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
        String sql = "SELECT instance_id, service_name, max(" + metric.maxColumn() + ") AS m FROM cagg_instance_1m"
                + " WHERE bucket >= ? AND bucket < ? GROUP BY instance_id, service_name"
                + " ORDER BY m DESC, instance_id LIMIT ?";
        return timed(
                "q6_top",
                () -> jdbc.query(
                        sql,
                        (rs, i) -> new TopEntry(rs.getString(1), rs.getString(2), rs.getDouble(3)),
                        ts(floor(from, Granularity.MINUTE)),
                        ts(to),
                        n));
    }

    @Override
    public Totals totals(Instant from, Instant to) {
        String sql = "SELECT coalesce(sum(samples), 0), coalesce(sum(anomaly_count), 0),"
                + " count(DISTINCT service_name), count(DISTINCT instance_id)"
                + " FROM cagg_instance_1m WHERE bucket >= ? AND bucket < ?";
        return timed("summary", () -> {
            Instant start = floor(from, Granularity.MINUTE);
            long[] row = jdbc.queryForObject(
                    sql,
                    (rs, i) -> new long[] {rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)},
                    ts(start),
                    ts(to));
            return new Totals(row[0], row[1], row[2], row[3], activeModel(start, to));
        });
    }
}
