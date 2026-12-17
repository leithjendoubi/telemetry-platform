package com.telemetry.alerting.adapters.out.persistence;

import com.telemetry.alerting.application.port.AlertStore;
import com.telemetry.alerting.application.port.SuppressionRuleStore;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.persistence.EntityManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

/** The JPA stores, declared here because their Spring Data repositories are private to this package. */
@Configuration
class PersistenceConfig {

    @Bean
    AlertStore alertStore(
            AlertJpaRepository repository,
            EntityManager em,
            JdbcTemplate jdbc,
            ContractRecords records,
            MeterRegistry registry) {
        return new JpaAlertStore(repository, em, jdbc, records, registry);
    }

    @Bean
    SuppressionRuleStore suppressionRuleStore(SuppressionRuleJpaRepository repository) {
        return new JpaSuppressionRuleStore(repository);
    }
}
