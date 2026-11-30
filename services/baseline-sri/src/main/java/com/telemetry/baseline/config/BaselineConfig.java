package com.telemetry.baseline.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.telemetry.baseline.auth.AgentStore;
import com.telemetry.baseline.detection.DetectionClient;
import com.telemetry.baseline.store.EventStore;
import com.telemetry.validation.BatchValidator;
import java.time.Clock;
import org.springframework.boot.http.client.ClientHttpRequestFactoryBuilder;
import org.springframework.boot.http.client.ClientHttpRequestFactorySettings;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

/** Wiring of B0. */
@Configuration
public class BaselineConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    BatchValidator batchValidator(BaselineProperties props, Clock clock) {
        return new BatchValidator(clock, props.maxEventAge(), props.maxClockSkew());
    }

    @Bean
    AgentStore agentStore(JdbcTemplate jdbc, BaselineProperties props) {
        return new AgentStore(jdbc, props.agentCacheTtl());
    }

    @Bean
    EventStore eventStore(JdbcTemplate jdbc, TransactionTemplate tx) {
        return new EventStore(jdbc, tx);
    }

    @Bean
    DetectionClient detectionClient(RestClient.Builder builder, BaselineProperties props, ObjectMapper mapper) {
        ClientHttpRequestFactorySettings settings = ClientHttpRequestFactorySettings.defaults()
                .withConnectTimeout(props.detectionTimeout())
                .withReadTimeout(props.detectionTimeout());
        RestClient http = builder.baseUrl(props.detectionUrl())
                .requestFactory(ClientHttpRequestFactoryBuilder.jdk().build(settings))
                .build();
        return new DetectionClient(http, mapper);
    }
}
