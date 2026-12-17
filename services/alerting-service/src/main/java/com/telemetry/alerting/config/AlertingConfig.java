package com.telemetry.alerting.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.telemetry.alerting.adapters.in.kafka.EpisodeListener;
import com.telemetry.alerting.adapters.in.kafka.EpisodeParser;
import com.telemetry.alerting.adapters.in.scheduling.MaintenanceJobs;
import com.telemetry.alerting.adapters.out.kafka.OutboxRelay;
import com.telemetry.alerting.adapters.out.persistence.ContractRecords;
import com.telemetry.alerting.adapters.out.persistence.JdbcAlertQueries;
import com.telemetry.alerting.adapters.out.webhook.WebhookNotifications;
import com.telemetry.alerting.adapters.out.webhook.WebhookSender;
import com.telemetry.alerting.application.AlertService;
import com.telemetry.alerting.application.SuppressionService;
import com.telemetry.alerting.application.TimeSource;
import com.telemetry.alerting.application.port.AlertQueries;
import com.telemetry.alerting.application.port.AlertStore;
import com.telemetry.alerting.application.port.Notifications;
import com.telemetry.alerting.application.port.SuppressionRuleStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.FixedBackOff;

/** Wires the hexagon: application services get their ports, adapters get the services. */
@Configuration
public class AlertingConfig {

    private static final Logger LOG = LoggerFactory.getLogger(AlertingConfig.class);

    @Bean
    @ConditionalOnMissingBean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    TimeSource timeSource(Clock clock) {
        return new TimeSource(clock);
    }

    @Bean
    ContractRecords contractRecords(ObjectMapper mapper) {
        return new ContractRecords(mapper);
    }

    @Bean
    AlertQueries alertQueries(JdbcTemplate jdbc, ContractRecords records) {
        return new JdbcAlertQueries(jdbc, records);
    }

    @Bean
    Notifications notifications(
            JdbcTemplate jdbc, ObjectMapper mapper, @Value("${alerting.webhook.url:}") String webhookUrl) {
        return new WebhookNotifications(jdbc, mapper, !webhookUrl.isBlank());
    }

    @Bean
    AlertService alertService(
            AlertStore alerts,
            SuppressionRuleStore rules,
            Notifications notifications,
            TimeSource time,
            @Value("${alerting.stale.after}") Duration staleAfter) {
        return new AlertService(alerts, rules, notifications, time, staleAfter);
    }

    @Bean
    SuppressionService suppressionService(SuppressionRuleStore rules, TimeSource time) {
        return new SuppressionService(rules, time);
    }

    @Bean
    EpisodeParser episodeParser(ObjectMapper mapper) {
        return new EpisodeParser(mapper);
    }

    @Bean
    EpisodeListener episodeListener(
            EpisodeParser parser,
            AlertService service,
            KafkaTemplate<byte[], byte[]> kafka,
            @Value("${alerting.kafka.dlq-topic}") String dlqTopic,
            @Value("${spring.application.name}/${alerting.version}") String producerName,
            Clock clock,
            MeterRegistry registry) {
        return new EpisodeListener(parser, service, kafka, dlqTopic, producerName, clock, registry);
    }

    @Bean
    OutboxRelay outboxRelay(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            KafkaTemplate<byte[], byte[]> kafka,
            Clock clock,
            @Value("${spring.application.name}/${alerting.version}") String producerName,
            @Value("${alerting.outbox.send-timeout}") Duration sendTimeout,
            MeterRegistry registry) {
        return new OutboxRelay(jdbc, tx, kafka, clock, producerName, sendTimeout, registry);
    }

    @Bean
    @ConditionalOnExpression("!'${alerting.webhook.url:}'.isBlank()")
    WebhookSender webhookSender(
            JdbcTemplate jdbc,
            Clock clock,
            @Value("${alerting.webhook.url}") URI url,
            @Value("${alerting.webhook.timeout}") Duration timeout,
            MeterRegistry registry) {
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        return new WebhookSender(jdbc, http, url, clock, timeout, registry);
    }

    @Bean
    MaintenanceJobs maintenanceJobs(AlertService alerts, SuppressionService suppressions) {
        return new MaintenanceJobs(alerts, suppressions);
    }

    /**
     * A record that fails for a passing reason (database down) is retried every 2 s, forever, without committing its
     * offset. Contract violations never get here: the listener dead-letters them itself.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(@Value("${alerting.kafka.retry-interval-ms}") long retryMs) {
        DefaultErrorHandler handler =
                new DefaultErrorHandler(new FixedBackOff(retryMs, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setRetryListeners((record, e, attempt) -> {
            if (attempt == 1 || attempt % 30 == 0) { // the first failure, then once a minute
                LOG.warn(
                        "record {}-{}@{} failed (attempt {}), retrying: {}",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        attempt,
                        rootCause(e).toString());
            }
        });
        return handler;
    }

    private static Throwable rootCause(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t;
    }
}
