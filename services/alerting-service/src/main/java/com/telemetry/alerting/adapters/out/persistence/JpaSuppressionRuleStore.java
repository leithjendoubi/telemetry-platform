package com.telemetry.alerting.adapters.out.persistence;

import com.telemetry.alerting.application.port.SuppressionRuleStore;
import com.telemetry.alerting.domain.Actor;
import com.telemetry.alerting.domain.ScopeType;
import com.telemetry.alerting.domain.SuppressionRule;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** {@link SuppressionRuleStore} on Spring Data JPA. */
public class JpaSuppressionRuleStore implements SuppressionRuleStore {

    private final SuppressionRuleJpaRepository repository;

    public JpaSuppressionRuleStore(SuppressionRuleJpaRepository repository) {
        this.repository = repository;
    }

    @Override
    public List<SuppressionRule> findActive(Instant now) {
        return repository.findByActiveTrueAndExpiresAtAfter(now).stream()
                .map(JpaSuppressionRuleStore::toDomain)
                .toList();
    }

    @Override
    public List<SuppressionRule> findExpired(Instant now) {
        return repository.findByActiveTrueAndExpiresAtLessThanEqual(now).stream()
                .map(JpaSuppressionRuleStore::toDomain)
                .toList();
    }

    @Override
    public List<SuppressionRule> findAll(Boolean active, Instant now) {
        return repository.findAllByOrderByActiveDescCreatedAtDesc().stream()
                .map(JpaSuppressionRuleStore::toDomain)
                .filter(rule -> active == null || rule.isActiveAt(now) == active)
                .sorted((a, b) -> Boolean.compare(b.isActiveAt(now), a.isActiveAt(now)))
                .toList();
    }

    @Override
    public Optional<SuppressionRule> findById(UUID ruleId) {
        return repository.findById(ruleId).map(JpaSuppressionRuleStore::toDomain);
    }

    @Override
    public void save(SuppressionRule rule) {
        SuppressionRuleEntity e = repository.findById(rule.id()).orElseGet(SuppressionRuleEntity::new);
        e.id = rule.id();
        e.scopeType = rule.scopeType().name();
        e.scopeValue = rule.scopeValue();
        e.expiresAt = rule.expiresAt();
        e.reason = rule.reason();
        e.createdBy = rule.createdBy().name();
        e.createdAt = rule.createdAt();
        e.active = rule.active();
        e.endedAt = rule.endedAt();
        e.endedBy = rule.endedBy();
        repository.save(e);
    }

    private static SuppressionRule toDomain(SuppressionRuleEntity e) {
        return SuppressionRule.restore(
                e.id,
                ScopeType.valueOf(e.scopeType),
                e.scopeValue,
                e.expiresAt,
                e.reason,
                Actor.operator(e.createdBy),
                e.createdAt,
                e.active,
                e.endedAt,
                e.endedBy);
    }
}
