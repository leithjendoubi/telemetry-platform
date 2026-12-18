package com.telemetry.analytics.query;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.filter.ShallowEtagHeaderFilter;

/**
 * Wiring of the read side. {@code analytics.query.mode} chooses the query path on the same REST API (spec 13.3):
 * {@code optimised} (default; aggregates, response cache, ETags) or {@code naive} (baseline B1; no cache).
 */
@Configuration
public class QueryConfig {

    /**
     * "Now" of the API windows (/summary, /services, /top). {@code analytics.clock.fixed} pins it for benchmark
     * runs on a historical dataset (D1 lies in the past); empty means the system clock.
     */
    @Bean
    Clock analyticsClock(@Value("${analytics.clock.fixed:}") String fixed) {
        return fixed.isBlank() ? Clock.systemUTC() : Clock.fixed(Instant.parse(fixed), ZoneOffset.UTC);
    }

    @Bean
    Queries queries(
            JdbcTemplate jdbc,
            MeterRegistry registry,
            Clock analyticsClock,
            @Value("${analytics.query.mode:optimised}") String mode,
            @Value("${analytics.query.cache-size:10000}") long cacheSize) {
        return switch (mode) {
            case "optimised" -> new CachingQueries(new OptimisedQueries(jdbc, registry), analyticsClock, cacheSize);
            case "naive" -> new NaiveQueries(jdbc, registry);
            default ->
                throw new IllegalStateException(
                        "analytics.query.mode must be 'optimised' or 'naive', not '" + mode + "'");
        };
    }

    /**
     * FR-ANA-06: strong ETag (hash of the body) on every query response; a matching If-None-Match gets 304 without
     * a body. Off in naive mode (B1 has no cache of any kind).
     */
    @Bean
    @ConditionalOnProperty(name = "analytics.query.mode", havingValue = "optimised", matchIfMissing = true)
    FilterRegistrationBean<ShallowEtagHeaderFilter> etagFilter() {
        FilterRegistrationBean<ShallowEtagHeaderFilter> bean =
                new FilterRegistrationBean<>(new ShallowEtagHeaderFilter());
        bean.addUrlPatterns("/api/v1/analytics/*");
        return bean;
    }
}
