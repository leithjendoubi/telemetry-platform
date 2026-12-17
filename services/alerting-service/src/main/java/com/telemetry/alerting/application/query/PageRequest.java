package com.telemetry.alerting.application.query;

import com.telemetry.alerting.domain.AlertState;
import java.time.Instant;
import java.util.UUID;

/**
 * One page of GET /alerts: optional filters, and the position after which to continue (the raisedAt and id of the
 * last alert of the previous page; null for the first page). Newest first.
 */
public record PageRequest(AlertState state, String service, Instant afterRaisedAt, UUID afterId, int limit) {}
