package com.telemetry.alerting.adapters.out.kafka;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Transactional-outbox relay (FR-ALR-05). Every 250 ms: lock the oldest unpublished outbox rows, send them in id
 * order with the idempotent producer, wait for Kafka's acknowledgements, and mark the acknowledged prefix published,
 * all in one database transaction. A crash between the send and the commit publishes those rows again: delivery is
 * at-least-once, consumers de-duplicate (timelineId, labelId). {@code FOR UPDATE SKIP LOCKED} keeps two instances
 * from sending the same row at the same time.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    static final int BATCH = 200;

    private record Row(long id, String topic, String key, String type, String payload, Instant createdAt) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<byte[], byte[]> kafka;
    private final Clock clock;
    private final String producerName;
    private final Duration sendTimeout;

    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong oldestAgeMs = new AtomicLong();
    private final Counter published;
    private final Counter failures;
    private final Timer delay;

    public OutboxRelay(
            JdbcTemplate jdbc,
            TransactionTemplate tx,
            KafkaTemplate<byte[], byte[]> kafka,
            Clock clock,
            String producerName,
            Duration sendTimeout,
            MeterRegistry registry) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.clock = clock;
        this.producerName = producerName;
        this.sendTimeout = sendTimeout;
        Gauge.builder("alerting_outbox_pending", pending, AtomicLong::get)
                .description("outbox rows not yet published")
                .register(registry);
        Gauge.builder("alerting_outbox_oldest_age_seconds", oldestAgeMs, a -> a.get() / 1000.0)
                .description("age of the oldest unpublished outbox row")
                .register(registry);
        this.published = Counter.builder("alerting_outbox_published_total").register(registry);
        this.failures =
                Counter.builder("alerting_outbox_publish_failures_total").register(registry);
        this.delay = Timer.builder("alerting_outbox_publish_delay")
                .description("from the outbox insert to Kafka's acknowledgement")
                .publishPercentileHistogram()
                .register(registry);
    }

    @Scheduled(fixedDelayString = "${alerting.outbox.poll-interval-ms}")
    public void relay() {
        try {
            Integer n;
            do {
                n = tx.execute(status -> publishBatch());
            } while (n != null && n == BATCH);
        } catch (RuntimeException e) {
            failures.increment();
            log.warn("outbox relay failed, retrying in the next round: {}", e.toString());
        }
        refreshGauges();
    }

    /** Publishes one batch; returns how many rows were published (BATCH means: maybe more are waiting). */
    int publishBatch() {
        List<Row> rows = jdbc.query(
                "select id, topic, event_key, event_type, payload::text as payload, created_at from outbox"
                        + " where published_at is null order by id limit ? for update skip locked",
                (rs, i) -> new Row(
                        rs.getLong("id"),
                        rs.getString("topic"),
                        rs.getString("event_key"),
                        rs.getString("event_type"),
                        rs.getString("payload"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant()),
                BATCH);
        if (rows.isEmpty()) {
            return 0;
        }
        List<CompletableFuture<SendResult<byte[], byte[]>>> sent = new ArrayList<>(rows.size());
        for (Row row : rows) {
            sent.add(kafka.send(record(row)));
        }
        List<Long> acknowledged = new ArrayList<>(rows.size());
        Instant now = clock.instant();
        for (int i = 0; i < rows.size(); i++) {
            try {
                sent.get(i).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                // keep order: stop at the first failure; this row and the later ones are sent again next round
                failures.increment();
                log.warn(
                        "outbox row {} not acknowledged by Kafka: {}",
                        rows.get(i).id(),
                        e.toString());
                break;
            }
            acknowledged.add(rows.get(i).id());
            delay.record(Duration.between(rows.get(i).createdAt(), now));
        }
        if (!acknowledged.isEmpty()) {
            jdbc.update(con -> {
                var ps = con.prepareStatement("update outbox set published_at = ? where id = any(?)");
                ps.setObject(1, OffsetDateTime.ofInstant(now, ZoneOffset.UTC));
                Array ids = con.createArrayOf("bigint", acknowledged.toArray());
                ps.setArray(2, ids);
                return ps;
            });
            published.increment(acknowledged.size());
        }
        return acknowledged.size() == rows.size() ? rows.size() : -1;
    }

    /** Published rows are kept 7 days for diagnosis, then deleted (hourly). */
    @Scheduled(fixedDelayString = "PT1H", initialDelayString = "PT5M")
    public void prune() {
        int n = jdbc.update("delete from outbox where published_at < now() - interval '7 days'");
        if (n > 0) {
            log.info("pruned {} published outbox rows", n);
        }
    }

    private ProducerRecord<byte[], byte[]> record(Row row) {
        ProducerRecord<byte[], byte[]> r = new ProducerRecord<>(row.topic(), bytes(row.key()), bytes(row.payload()));
        r.headers().add("event-type", bytes(row.type()));
        r.headers().add("schema-version", bytes("1.0"));
        r.headers().add("produced-at", bytes(clock.instant().toString()));
        r.headers().add("producer", bytes(producerName));
        return r;
    }

    private void refreshGauges() {
        try {
            jdbc.query("select count(*) as n, min(created_at) as oldest from outbox where published_at is null", rs -> {
                pending.set(rs.getLong("n"));
                OffsetDateTime oldest = rs.getObject("oldest", OffsetDateTime.class);
                oldestAgeMs.set(
                        oldest == null
                                ? 0
                                : Math.max(
                                        0,
                                        Duration.between(oldest.toInstant(), clock.instant())
                                                .toMillis()));
            });
        } catch (RuntimeException e) {
            log.debug("outbox gauges not refreshed: {}", e.toString());
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
