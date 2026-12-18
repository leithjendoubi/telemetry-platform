package com.telemetry.analytics.query;

import java.util.Map;

/**
 * Contract metric name (telemetry-batch.1.0.json) -> column of telemetry_event (spec 8.4). Only these strings are
 * ever put into SQL, so the metric parameter cannot inject SQL.
 */
public final class SeriesColumns {

    public static final Map<String, String> METRIC_COLUMNS = Map.ofEntries(
            Map.entry("cpuUsagePercent", "cpu_usage_pct"),
            Map.entry("memoryUsedBytes", "mem_used_bytes"),
            Map.entry("memoryLimitBytes", "mem_limit_bytes"),
            Map.entry("networkRxBytesPerSec", "net_rx_bps"),
            Map.entry("networkTxBytesPerSec", "net_tx_bps"),
            Map.entry("diskReadBytesPerSec", "disk_read_bps"),
            Map.entry("diskWriteBytesPerSec", "disk_write_bps"),
            Map.entry("activeThreadCount", "active_threads"),
            Map.entry("httpRequestsPerSec", "http_rps"),
            Map.entry("httpErrorRatePercent", "http_error_pct"),
            Map.entry("httpLatencyP95Ms", "http_p95_ms"),
            Map.entry("gcPauseMsPerMin", "gc_pause_ms_min"));

    private SeriesColumns() {}

    static boolean isColumn(String column) {
        return METRIC_COLUMNS.containsValue(column);
    }
}
