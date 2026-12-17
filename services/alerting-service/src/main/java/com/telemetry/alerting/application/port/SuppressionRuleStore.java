package com.telemetry.alerting.application.port;

import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Persistence of suppression rules (spec 7.3 SuppressionRuleRepository). */
public interface SuppressionRuleStore {

    /** Rules not ended by an operator and not yet expired at {@code now}. */
    List<SuppressionRule> findActive(Instant now);

    /** Rules still flagged active whose expiry has passed (to be marked ended). */
    List<SuppressionRule> findExpired(Instant now);

    /** All rules, active ones first; {@code active} null = all. */
    List<SuppressionRule> findAll(Boolean active, Instant now);

    Optional<SuppressionRule> findById(UUID ruleId);

    void save(SuppressionRule rule);
}
