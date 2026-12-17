package com.telemetry.alerting.adapters.out.persistence;

import com.telemetry.alerting.application.port.AlertQueries;
import com.telemetry.alerting.application.query.AlertDetailView;
import com.telemetry.alerting.application.query.AlertPage;
import com.telemetry.alerting.application.query.AlertView;
import com.telemetry.alerting.application.query.PageRequest;
import com.telemetry.alerting.application.query.TimelineEntryView;
import com.telemetry.alerting.domain.AlertState;
import com.telemetry.alerting.domain.Severity;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;

/** Read side of the alerting API in plain SQL (the indexes of V1 serve exactly these queries). */
public class JdbcAlertQueries implements AlertQueries {

    private static final String ALERT_COLUMNS = "id, episode_id, service_name, instance_id, severity, state,"
            + " opened_at, detected_at, raised_at, acknowledged_at, closed_at, peak_probability, model_version,"
            + " explanation::text as explanation, confirmed";
    private static final String TIMELINE_COLUMNS =
            "id, alert_id, type, from_state, to_state, actor, reason, at, payload::text as payload";

    private final JdbcTemplate jdbc;
    private final ContractRecords records;

    public JdbcAlertQueries(JdbcTemplate jdbc, ContractRecords records) {
        this.jdbc = jdbc;
        this.records = records;
    }

    @Override
    public AlertPage page(PageRequest request) {
        StringBuilder sql = new StringBuilder("select " + ALERT_COLUMNS + " from alert where true");
        List<Object> args = new ArrayList<>();
        if (request.state() != null) {
            sql.append(" and state = ?");
            args.add(request.state().name());
        }
        if (request.service() != null) {
            sql.append(" and service_name = ?");
            args.add(request.service());
        }
        if (request.afterRaisedAt() != null) {
            sql.append(" and (raised_at, id) < (?, ?)");
            args.add(utc(request.afterRaisedAt()));
            args.add(request.afterId());
        }
        sql.append(" order by raised_at desc, id desc limit ?");
        args.add(request.limit() + 1);
        List<AlertView> rows = jdbc.query(sql.toString(), this::alert, args.toArray());
        boolean hasMore = rows.size() > request.limit();
        return new AlertPage(hasMore ? rows.subList(0, request.limit()) : rows, hasMore);
    }

    @Override
    public Optional<AlertDetailView> detail(UUID alertId) {
        List<AlertView> found =
                jdbc.query("select " + ALERT_COLUMNS + " from alert where id = ?", this::alert, alertId);
        if (found.isEmpty()) {
            return Optional.empty();
        }
        List<TimelineEntryView> timeline = jdbc.query(
                "select " + TIMELINE_COLUMNS + " from alert_event where alert_id = ? order by id",
                JdbcAlertQueries::entry,
                alertId);
        return Optional.of(new AlertDetailView(found.get(0), timeline));
    }

    @Override
    public List<TimelineEntryView> timelineAfter(long afterId, int limit) {
        return jdbc.query(
                "select " + TIMELINE_COLUMNS + " from alert_event where id > ? order by id limit ?",
                JdbcAlertQueries::entry,
                afterId,
                limit);
    }

    @Override
    public long lastTimelineId() {
        Long last = jdbc.queryForObject("select max(id) from alert_event", Long.class);
        return last == null ? 0 : last;
    }

    private AlertView alert(ResultSet rs, int row) throws SQLException {
        return new AlertView(
                rs.getObject("id", UUID.class),
                rs.getObject("episode_id", UUID.class),
                rs.getString("service_name"),
                rs.getString("instance_id"),
                Severity.valueOf(rs.getString("severity")),
                AlertState.valueOf(rs.getString("state")),
                instant(rs, "opened_at"),
                instant(rs, "detected_at"),
                instant(rs, "raised_at"),
                instant(rs, "acknowledged_at"),
                instant(rs, "closed_at"),
                rs.getDouble("peak_probability"),
                rs.getString("model_version"),
                records.explanation(rs.getString("explanation")),
                rs.getBoolean("confirmed"));
    }

    private static TimelineEntryView entry(ResultSet rs, int row) throws SQLException {
        return new TimelineEntryView(
                rs.getLong("id"),
                rs.getObject("alert_id", UUID.class),
                rs.getString("type"),
                rs.getString("from_state"),
                rs.getString("to_state"),
                rs.getString("actor"),
                rs.getString("reason"),
                instant(rs, "at"),
                rs.getString("payload"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime t = rs.getObject(column, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }

    private static OffsetDateTime utc(Instant t) {
        return OffsetDateTime.ofInstant(t, ZoneOffset.UTC);
    }
}
