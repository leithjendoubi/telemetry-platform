package com.telemetry.alerting.application.query;

import java.util.List;

/** One page of alerts; {@code hasMore} tells whether a next page exists (the last item is its position). */
public record AlertPage(List<AlertView> items, boolean hasMore) {}
