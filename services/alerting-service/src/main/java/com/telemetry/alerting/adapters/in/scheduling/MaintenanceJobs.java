package com.telemetry.alerting.adapters.in.scheduling;

import com.telemetry.alerting.application.AlertService;
import com.telemetry.alerting.application.SuppressionService;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/** Periodic use cases: resolve alerts whose episode will never close, mark expired suppression rules ended. */
public class MaintenanceJobs {

    private static final Logger log = LoggerFactory.getLogger(MaintenanceJobs.class);

    private final AlertService alerts;
    private final SuppressionService suppressions;

    public MaintenanceJobs(AlertService alerts, SuppressionService suppressions) {
        this.alerts = alerts;
        this.suppressions = suppressions;
    }

    @Scheduled(fixedDelayString = "${alerting.stale.check-interval}", initialDelayString = "PT30S")
    public void resolveStale() {
        try {
            int n = 0;
            for (UUID id : alerts.staleAlerts(100)) {
                if (alerts.resolveStale(id)) {
                    n++;
                }
            }
            if (n > 0) {
                log.info("resolved {} alerts without an episode record for too long", n);
            }
        } catch (RuntimeException e) {
            log.warn("stale-alert check failed: {}", e.toString());
        }
    }

    @Scheduled(fixedDelayString = "${alerting.suppression.expiry-check-interval}", initialDelayString = "PT5S")
    public void expireRules() {
        try {
            int n = suppressions.expireDue();
            if (n > 0) {
                log.info("{} suppression rules expired", n);
            }
        } catch (RuntimeException e) {
            log.warn("suppression expiry check failed: {}", e.toString());
        }
    }
}
