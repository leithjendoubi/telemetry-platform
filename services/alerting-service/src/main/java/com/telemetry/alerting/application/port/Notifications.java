package com.telemetry.alerting.application.port;

import com.telemetry.alerting.domain.Alert;

/** FR-ALR-06: queue a webhook notification for an alert raised OPEN, in the caller's transaction. */
public interface Notifications {

    void alertRaised(Alert alert);
}
