package com.telemetry.analytics.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.List;

/**
 * The read queries of the query API (spec 8.2) and of the benchmark workload Q1-Q7 (spec 13.2). Two
 * implementations answer them on the same REST API (spec 13.3): {@link OptimisedQueries} (continuous aggregates,
 * indexes, hypertable chunks) and {@link NaiveQueries} (baseline B1: time_bucket on the raw table).
 */
public interface Queries {

    /** Q1: one row per service with samples in [from, to). */
    record ServiceHealth(
            String service,
            long instances,
            long samples,
            Instant lastSeen,
            double cpuAvg,
            double latencyP95Max,
            double errorRateAvg,
            long anomalies) {}

    /** One bucket of a service series. {@code max} is null when the aggregate keeps no maximum. */
    record Bucket(Instant time, double value, Double max, long samples) {}

    /** One point of an instance series; {@code max} and {@code samples} only for aggregated points. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Point(Instant time, double value, Double max, Long samples, double anomalyProb, boolean isAnomaly) {}

    record AnomalyEvent(
            String eventId, String instanceId, String service, Instant time, double anomalyProb, String modelVersion) {}

    record AnomalyCount(Instant time, long anomalies, long samples) {}

    record TopEntry(String instanceId, String service, double max) {}

    record Totals(long events, long anomalies, long services, long instances, String activeModel) {}

    /** Position in a feed or a raw series: the last row returned. */
    record Position(Instant time, String eventId) {}

    List<ServiceHealth> fleet(Instant from, Instant to);

    List<Bucket> serviceSeries(String service, AggregateMetric metric, Instant from, Instant to, Granularity g);

    /**
     * Raw points of [from, to) strictly after {@code after} when it is given, in time order, at most {@code limit}.
     * One instance has one sample per timestamp (the primary key and the simulator's 15-second grid), so the time
     * alone is a safe cursor.
     */
    List<Point> instanceRaw(String instanceId, String column, Instant from, Instant to, Instant after, int limit);

    List<Point> instanceMinutes(String instanceId, AggregateMetric metric, Instant from, Instant to);

    /** {@code service} may be null: the whole fleet. */
    List<AnomalyCount> anomalyCounts(Instant from, Instant to, String service, Granularity g);

    /** Newest first, strictly before {@code before} when it is given. */
    List<AnomalyEvent> anomalyFeed(Instant from, Instant to, String service, Position before, int limit);

    List<TopEntry> top(AggregateMetric metric, Instant from, Instant to, int n);

    Totals totals(Instant from, Instant to);
}
