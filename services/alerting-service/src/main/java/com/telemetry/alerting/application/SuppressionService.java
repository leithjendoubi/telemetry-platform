package com.telemetry.alerting.application;

import com.telemetry.alerting.application.port.SuppressionRuleStore;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.Reason;
import com.telemetry.alerting.domain.ScopeType;
import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.transaction.annotation.Transactional;

/** Use cases of suppression rules (FR-ALR-03, 04). */
public class SuppressionService {

    private final SuppressionRuleStore rules;
    private final TimeSource time;

    public SuppressionService(SuppressionRuleStore rules, TimeSource time) {
        this.rules = rules;
        this.time = time;
    }

    @Transactional
    public SuppressionRule create(ScopeType scopeType, String scopeValue, Duration ttl, Reason reason, Actor actor) {
        SuppressionRule rule =
                SuppressionRule.create(UUID.randomUUID(), scopeType, scopeValue, ttl, reason, actor, time.now());
        rules.save(rule);
        return rule;
    }

    /** Ends a rule now. False if it had ended already (by an operator or by its expiry). */
    @Transactional
    public boolean end(UUID ruleId, Actor actor) {
        SuppressionRule rule =
                rules.findById(ruleId).orElseThrow(() -> new AlertNotFoundException("no suppression rule " + ruleId));
        boolean ended = rule.end(actor, time.now());
        rules.save(rule);
        return ended;
    }

    @Transactional(readOnly = true)
    public List<SuppressionRule> list(Boolean active) {
        return rules.findAll(active, time.now());
    }

    /**
     * Marks rules whose time is up as ended. Matching never needs this (it compares with the clock), it keeps the
     * stored {@code active} flag correct for the audit and the API.
     */
    @Transactional
    public int expireDue() {
        Instant now = time.now();
        int n = 0;
        for (SuppressionRule rule : rules.findExpired(now)) {
            if (rule.expire(now)) {
                rules.save(rule);
                n++;
            }
        }
        return n;
    }
}
