package com.telemetry.analytics.query;

import java.util.Arrays;
import java.util.Optional;

/**
 * The metrics kept in the continuous aggregates (V3 migration, spec 8.4), with the SQL that computes each one
 * from the aggregates (optimised path) and from the raw rows (naive path, baseline B1 of spec 13.3). Only these
 * constant strings are ever put into SQL, so a metric parameter cannot inject SQL.
 */
public enum AggregateMetric {
    CPU("cpuUsagePercent", "cpu_sum", "cpu_max", "cpu_usage_pct", "cpuUsagePercent"),
    MEMORY_RATIO("memoryUsageRatio", "mem_ratio_sum", null, "mem_used_bytes::double precision / mem_limit_bytes", null),
    LATENCY("httpLatencyP95Ms", "latency_sum", "latency_max", "http_p95_ms", "httpLatencyP95Ms"),
    ERROR_RATE("httpErrorRatePercent", "error_sum", null, "http_error_pct", "httpErrorRatePercent"),
    THREADS("activeThreadCount", "threads_sum", null, "active_threads", "activeThreadCount"),
    ANOMALY_RATE("anomalyRate", "anomaly_count", null, "CASE WHEN is_anomaly THEN 1.0 ELSE 0.0 END", null);

    private final String apiName;
    private final String sumColumn;
    private final String maxColumn;
    private final String rawExpression;
    private final String ingestMetric;

    AggregateMetric(String apiName, String sumColumn, String maxColumn, String rawExpression, String ingestMetric) {
        this.apiName = apiName;
        this.sumColumn = sumColumn;
        this.maxColumn = maxColumn;
        this.rawExpression = rawExpression;
        this.ingestMetric = ingestMetric;
    }

    public String apiName() {
        return apiName;
    }

    /** Column of the aggregate holding the bucket's sum; the average is sum / samples. */
    String sumColumn() {
        return sumColumn;
    }

    /** Column of the aggregate holding the bucket's maximum, or null when the aggregate keeps none. */
    String maxColumn() {
        return maxColumn;
    }

    boolean hasMax() {
        return maxColumn != null;
    }

    /** The per-row value on telemetry_event. */
    String rawExpression() {
        return rawExpression;
    }

    public static Optional<AggregateMetric> fromApiName(String name) {
        return Arrays.stream(values()).filter(m -> m.apiName.equals(name)).findFirst();
    }

    /** The aggregate holding an ingest-contract metric of the instance series, if one does. */
    public static Optional<AggregateMetric> forIngestMetric(String metric) {
        return Arrays.stream(values())
                .filter(m -> metric.equals(m.ingestMetric))
                .findFirst();
    }
}
