package com.telemetry.alerting.application.query;

import java.util.List;

/** An alert with its whole timeline, oldest entry first. */
public record AlertDetailView(AlertView alert, List<TimelineEntryView> timeline) {}
