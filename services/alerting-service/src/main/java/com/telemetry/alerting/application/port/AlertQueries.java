package com.telemetry.alerting.application.port;

import com.telemetry.alerting.application.query.AlertDetailView;
import com.telemetry.alerting.application.query.AlertPage;
import com.telemetry.alerting.application.query.PageRequest;
import com.telemetry.alerting.application.query.TimelineEntryView;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Read side of the alerting API (spec 8.2). */
public interface AlertQueries {

    AlertPage page(PageRequest request);

    Optional<AlertDetailView> detail(UUID alertId);

    /** Timeline entries of all alerts with an id greater than {@code afterId}, in id order (SSE stream). */
    List<TimelineEntryView> timelineAfter(long afterId, int limit);

    /** Highest timeline id so far, 0 when there is none. */
    long lastTimelineId();
}
