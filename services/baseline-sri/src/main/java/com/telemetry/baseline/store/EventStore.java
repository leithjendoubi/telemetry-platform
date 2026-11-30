package com.telemetry.baseline.store;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.telemetry.baseline.detection.DetectionClient.Scored;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Synchronous insert of B0 into baseline_db's telemetry_event (the columns of spec 8.4): one JDBC batch in one
 * transaction on the request thread. ON CONFLICT DO NOTHING keeps a re-sent event from failing the request.
 */
public class EventStore {

    static final String INSERT = """
            INSERT INTO telemetry_event (
                event_time, event_id, instance_id, service_name, environment, region, received_at, scored_at,
                cpu_usage_pct, mem_used_bytes, mem_limit_bytes, net_rx_bps, net_tx_bps, disk_read_bps, disk_write_bps,
                active_threads, http_rps, http_error_pct, http_p95_ms, gc_pause_ms_min,
                anomaly_prob, is_anomaly, is_warmup, model_version)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, false, ?)
            ON CONFLICT DO NOTHING
            """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;

    public EventStore(JdbcTemplate jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    /** Stores the accepted events with their predictions; returns how many rows were new. */
    public int insert(List<ObjectNode> events, List<Scored> scored, Instant receivedAt) {
        Integer inserted = tx.execute(status -> {
            int[] counts = jdbc.batchUpdate(INSERT, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    set(ps, events.get(i), scored.get(i), receivedAt);
                }

                @Override
                public int getBatchSize() {
                    return events.size();
                }
            });
            int sum = 0;
            for (int c : counts) {
                sum += Math.max(c, 0);
            }
            return sum;
        });
        return inserted == null ? 0 : inserted;
    }

    private static void set(PreparedStatement ps, ObjectNode e, Scored s, Instant receivedAt) throws SQLException {
        JsonNode r = e.get("resource");
        JsonNode m = e.get("metrics");
        ps.setTimestamp(1, Timestamp.from(Instant.parse(e.get("timestamp").asText())));
        ps.setObject(2, UUID.fromString(e.get("eventId").asText()));
        ps.setString(3, r.get("instanceId").asText());
        ps.setString(4, r.get("serviceName").asText());
        ps.setString(5, r.get("environment").asText());
        ps.setString(6, r.get("region").asText());
        ps.setTimestamp(7, Timestamp.from(receivedAt));
        ps.setTimestamp(8, Timestamp.from(s.scoredAt()));
        ps.setFloat(9, (float) m.get("cpuUsagePercent").asDouble());
        ps.setLong(10, m.get("memoryUsedBytes").asLong());
        ps.setLong(11, m.get("memoryLimitBytes").asLong());
        ps.setFloat(12, (float) m.get("networkRxBytesPerSec").asDouble());
        ps.setFloat(13, (float) m.get("networkTxBytesPerSec").asDouble());
        ps.setFloat(14, (float) m.get("diskReadBytesPerSec").asDouble());
        ps.setFloat(15, (float) m.get("diskWriteBytesPerSec").asDouble());
        ps.setInt(16, m.get("activeThreadCount").asInt());
        ps.setFloat(17, (float) m.get("httpRequestsPerSec").asDouble());
        ps.setFloat(18, (float) m.get("httpErrorRatePercent").asDouble());
        ps.setFloat(19, (float) m.get("httpLatencyP95Ms").asDouble());
        ps.setFloat(20, (float) m.get("gcPauseMsPerMin").asDouble());
        ps.setFloat(21, (float) s.probability());
        ps.setBoolean(22, s.isAnomaly());
        ps.setString(23, s.modelVersion());
    }
}
