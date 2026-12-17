package com.telemetry.alerting.adapters.out.persistence;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

interface SuppressionRuleJpaRepository extends JpaRepository<SuppressionRuleEntity, UUID> {

    List<SuppressionRuleEntity> findByActiveTrueAndExpiresAtAfter(Instant now);

    List<SuppressionRuleEntity> findByActiveTrueAndExpiresAtLessThanEqual(Instant now);

    List<SuppressionRuleEntity> findAllByOrderByActiveDescCreatedAtDesc();
}
