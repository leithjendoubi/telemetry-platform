package com.telemetry.alerting.adapters.in.kafka;

import com.telemetry.alerting.adapters.in.kafka.EpisodeParser.PoisonRecordException;
import com.telemetry.alerting.application.AlertService;
import com.telemetry.alerting.domain.EpisodeRecord;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Consumes anomaly.episode.v1 (FR-ALR-01). One record = one transaction of {@link AlertService#onEpisode}; the
 * offset is committed after it. A failure (database down) is retried by the container's error handler without
 * committing; the use case is idempotent, so re-applying records is harmless. Records that break the contract go to
 * anomaly.episode.v1.dlq with the reason, and are never retried.
 */
public class EpisodeListener {

    private static final Logger log = LoggerFactory.getLogger(EpisodeListener.class);

    private final EpisodeParser parser;
    private final AlertService service;
    private final KafkaTemplate<byte[], byte[]> dlqTemplate;
    private final String dlqTopic;
    private final String producerName;
    private final Clock clock;
    private final MeterRegistry registry;
    private final Timer raiseDelay;

    public EpisodeListener(
            EpisodeParser parser,
            AlertService service,
            KafkaTemplate<byte[], byte[]> dlqTemplate,
            String dlqTopic,
            String producerName,
            Clock clock,
            MeterRegistry registry) {
        this.parser = parser;
        this.service = service;
        this.dlqTemplate = dlqTemplate;
        this.dlqTopic = dlqTopic;
        this.producerName = producerName;
        this.clock = clock;
        this.registry = registry;
        this.raiseDelay = Timer.builder("alerting_raise_delay")
                .description("from detection publishing the opening record to the alert being stored (SLO-4)")
                .publishPercentileHistogram()
                .register(registry);
    }

    @KafkaListener(id = "alerting-service", topics = "${alerting.kafka.episode-topic}")
    public void onRecord(ConsumerRecord<String, byte[]> record) throws Exception {
        EpisodeRecord episode;
        try {
            episode = parser.parse(record.value());
        } catch (PoisonRecordException e) {
            deadLetter(record, e.getMessage());
            count("dead_lettered");
            return;
        }
        AlertService.Outcome outcome = service.onEpisode(episode);
        count(outcome.name().toLowerCase(java.util.Locale.ROOT));
        if (outcome == AlertService.Outcome.RAISED || outcome == AlertService.Outcome.RAISED_SUPPRESSED) {
            raiseDelay.record(Duration.between(episode.detectedAt(), clock.instant()));
            log.info(
                    "alert {} for episode {} of {}",
                    outcome == AlertService.Outcome.RAISED ? "raised" : "raised suppressed",
                    episode.episodeId(),
                    episode.subject().instanceId());
        }
    }

    private void count(String outcome) {
        Counter.builder("alerting_episode_records_total")
                .tag("outcome", outcome)
                .register(registry)
                .increment();
    }

    private void deadLetter(ConsumerRecord<String, byte[]> record, String reason) throws Exception {
        log.warn(
                "poison record {}[{}]@{} -> {}: {}",
                record.topic(),
                record.partition(),
                record.offset(),
                dlqTopic,
                reason);
        ProducerRecord<byte[], byte[]> out = new ProducerRecord<>(
                dlqTopic,
                null,
                record.key() == null ? null : record.key().getBytes(StandardCharsets.UTF_8),
                record.value());
        for (Header h : record.headers()) {
            out.headers().add(h);
        }
        out.headers().add("dlq-error", bytes(reason));
        out.headers().add("dlq-attempts", bytes("1"));
        out.headers().add("dlq-source-topic", bytes(record.topic()));
        out.headers().add("dlq-source-partition", bytes(Integer.toString(record.partition())));
        out.headers().add("dlq-source-offset", bytes(Long.toString(record.offset())));
        out.headers().add("producer", bytes(producerName));
        dlqTemplate.send(out).get(10, TimeUnit.SECONDS); // stored before the offset is committed
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
