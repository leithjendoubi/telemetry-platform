package com.telemetry.analytics;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.telemetry.analytics.ingest.ScoredEventParserTest;
import com.telemetry.analytics.query.AggregateMetric;
import com.telemetry.analytics.query.Granularity;
import com.telemetry.analytics.query.NaiveQueries;
import com.telemetry.analytics.query.OptimisedQueries;
import com.telemetry.analytics.query.Queries;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * The whole service against a real Kafka and a real TimescaleDB, both the same images as infra/compose.
 * The database is prepared by the real init script (infra/compose/init-db/01-create-databases.sh), so the
 * service connects exactly like in compose: database analytics_db, role analytics, extension pre-installed.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability // Spring Boot turns metrics export off in tests unless asked; /metrics is tested here
@ExtendWith(OutputCaptureExtension.class)
@Testcontainers
class AnalyticsIT {

    static final String TOPIC = "telemetry.scored.v1";
    static final String DLQ = "telemetry.scored.v1.dlq";
    static final String GROUP = "analytics-writer";
    static final String SUPER_PASSWORD = "test_super";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.1");

    @Container
    static final PostgreSQLContainer<?> DB = new PostgreSQLContainer<>(
                    DockerImageName.parse("timescale/timescaledb:2.17.2-pg16").asCompatibleSubstituteFor("postgres"))
            .withDatabaseName("postgres")
            .withUsername("postgres")
            .withPassword(SUPER_PASSWORD)
            .withEnv(Map.of(
                    "INGESTION_DB_USER",
                    "ingestion",
                    "INGESTION_DB_PASSWORD",
                    "ingestion_test",
                    "ANALYTICS_DB_USER",
                    "analytics",
                    "ANALYTICS_DB_PASSWORD",
                    "analytics_test",
                    "ALERTING_DB_USER",
                    "alerting",
                    "ALERTING_DB_PASSWORD",
                    "alerting_test"))
            .withCopyFileToContainer(
                    MountableFile.forClasspathResource("init-db/01-create-databases.sh", 0755),
                    "/docker-entrypoint-initdb.d/01-create-databases.sh");

    static KafkaProducer<String, byte[]> producer;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", () -> analyticsDbUrl());
        registry.add("spring.datasource.username", () -> "analytics");
        registry.add("spring.datasource.password", () -> "analytics_test");
        registry.add("analytics.kafka.retry-interval-ms", () -> "500");
    }

    @BeforeAll
    static void createTopics() throws Exception {
        try (AdminClient admin = admin()) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 12, (short) 1), new NewTopic(DLQ, 3, (short) 1)))
                    .all()
                    .get();
        }
        producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
    }

    @AfterAll
    static void closeProducer() {
        producer.close();
    }

    @Autowired
    TestRestTemplate http;

    // ------------------------------------------------------------------ schema

    @Test
    void flywayCreatedTheTableOfSpec84() throws Exception {
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            assertThat(
                            single(
                                    st,
                                    "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_name = 'telemetry_event'"))
                    .isEqualTo("1");
            assertThat(single(st, "SELECT tableowner FROM pg_tables WHERE tablename = 'telemetry_event'"))
                    .isEqualTo("analytics");
            assertThat(single(st, """
                    SELECT string_agg(a.attname, ',' ORDER BY k.ord)
                    FROM pg_index i
                    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                    WHERE i.indrelid = 'telemetry_event'::regclass AND i.indisprimary""")).isEqualTo("instance_id,event_time,event_id");
            assertThat(
                            single(
                                    st,
                                    "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'telemetry_event'"))
                    .isEqualTo("24");
            assertThat(single(
                            st,
                            "SELECT string_agg(indexname, ',' ORDER BY indexname) FROM pg_indexes "
                                    + "WHERE tablename = 'telemetry_event' AND indexname LIKE 'ix_%'"))
                    .isEqualTo("ix_event_anomaly_time,ix_event_service_time");
            assertThat(single(
                            st,
                            "SELECT column_name || ' ' || time_interval FROM timescaledb_information.dimensions "
                                    + "WHERE hypertable_name = 'telemetry_event'"))
                    .isEqualTo("event_time 1 day");
        }
    }

    /** Schema v1 (FR-ANA-02, spec 8.4): compression, retention and refresh policies with the spec's values. */
    @Test
    void schemaV1PoliciesHaveTheSpecValues() throws Exception {
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            assertThat(single(st, """
                    SELECT string_agg(attname || ':' || coalesce(segmentby_column_index::text, '-') || ':'
                                      || coalesce(orderby_column_index::text, '-') || ':' || coalesce(orderby_asc::text, '-'),
                                      ',' ORDER BY attname)
                    FROM timescaledb_information.compression_settings
                    WHERE hypertable_name = 'telemetry_event'
                    """)).isEqualTo("event_time:-:1:false,instance_id:1:-:-");
            Map<String, String> jobs = new HashMap<>();
            try (ResultSet rs = st.executeQuery("""
                    SELECT hypertable_name || ' ' || proc_name, coalesce(config->>'compress_after', config->>'drop_after',
                           (config->>'start_offset') || '/' || (config->>'end_offset')) || ' every ' || schedule_interval
                    FROM timescaledb_information.jobs WHERE proc_name LIKE 'policy_%'""")) {
                while (rs.next()) {
                    jobs.put(rs.getString(1), rs.getString(2));
                }
            }
            String caggTable =
                    "SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates"
                            + " WHERE view_name = '%s'";
            Map<String, String> hypertableOf = new HashMap<>();
            for (String view : List.of("cagg_service_1m", "cagg_service_5m", "cagg_service_1h", "cagg_instance_1m")) {
                hypertableOf.put(view, single(st, caggTable.formatted(view)));
            }
            assertThat(jobs)
                    .containsEntry("telemetry_event policy_compression", "7 days every 12:00:00")
                    .containsEntry("telemetry_event policy_retention", "90 days every 1 day")
                    .containsEntry(
                            hypertableOf.get("cagg_service_1m") + " policy_refresh_continuous_aggregate",
                            "02:00:00/00:01:00 every 00:01:00")
                    .containsEntry(hypertableOf.get("cagg_service_1m") + " policy_retention", "180 days every 1 day")
                    .containsEntry(hypertableOf.get("cagg_instance_1m") + " policy_retention", "180 days every 1 day")
                    .containsEntry(hypertableOf.get("cagg_service_1h") + " policy_retention", "2 years every 1 day");
            assertThat(single(st, """
                    SELECT string_agg(view_name || '=' || materialized_only, ',' ORDER BY view_name)
                    FROM timescaledb_information.continuous_aggregates"""))
                    .isEqualTo(
                            "cagg_instance_1m=false,cagg_service_1h=false,cagg_service_1m=false,cagg_service_5m=false");
        }
    }

    /** The hierarchy rolls up exactly: 1 h = sum of 5 min = sum of 1 min = the raw rows (sums, never averages). */
    @Test
    void continuousAggregatesRollUpExactly() throws Exception {
        String service = "cagg-" + UUID.randomUUID().toString().substring(0, 8);
        Instant from = Instant.now().truncatedTo(ChronoUnit.HOURS).minus(Duration.ofHours(4));
        Instant to = from.plus(Duration.ofHours(2));
        String insert = """
                INSERT INTO telemetry_event SELECT
                    timestamptz '%1$s' + n * interval '15 seconds', gen_random_uuid(), '%2$s-0' || (n %% 2), '%2$s',
                    'prod', 'eu-west-1', now(), now(), n %% 50, 512, 1024, 0, 0, 0, 0, 10 + n %% 7, 1, n %% 3, 100 + n %% 40,
                    0, (n %% 10) / 10.0, n %% 10 = 9, false, 'stub-0'
                FROM generate_series(0, %3$d) AS n""";
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            // real-time aggregation: a new row is visible in the 1-minute view before any refresh. The row must be from
            // now: the refresh policy runs every minute, and rows older than its last run wait for the next refresh.
            String live = service + "-live";
            st.execute(insert.formatted(Instant.now(), live, 0));
            String realTime = "SELECT sum(samples) FROM cagg_service_1m WHERE service_name = '%s'".formatted(live);
            assertThat(single(st, realTime)).isEqualTo("1");
            st.execute(insert.formatted(from, service, 479));

            for (String view : List.of("cagg_service_1m", "cagg_instance_1m", "cagg_service_5m", "cagg_service_1h")) {
                st.execute("CALL refresh_continuous_aggregate('%s', '%s', '%s')".formatted(view, from, to));
            }
            String raw = single(st, """
                    SELECT count(*) || '|' || sum(cpu_usage_pct) || '|' || max(http_p95_ms) || '|' || sum(active_threads)
                           || '|' || count(*) FILTER (WHERE is_anomaly) || '|' || round(sum(mem_used_bytes::float8 / mem_limit_bytes)::numeric, 6)
                    FROM telemetry_event WHERE service_name = '%s'""".formatted(service));
            String rollUp = """
                    SELECT sum(samples) || '|' || sum(cpu_sum) || '|' || max(latency_max) || '|' || sum(threads_sum)
                           || '|' || sum(anomaly_count) || '|' || round(sum(mem_ratio_sum)::numeric, 6)
                    FROM %s WHERE service_name = '%s'""";
            // n = 0..479: sum(n % 50) = 9 x 1225 + 435; max(100 + n % 40); sum(10 + n % 7) = 4800 + 68 x 21 + 6
            assertThat(raw).isEqualTo("480|11460|139|6234|48|240.000000");
            for (String view : List.of("cagg_service_1m", "cagg_service_5m", "cagg_service_1h", "cagg_instance_1m")) {
                assertThat(single(st, rollUp.formatted(view, service))).as(view).isEqualTo(raw);
            }
            assertThat(single(st, "SELECT count(*) FROM cagg_service_1h WHERE service_name = '%s'".formatted(service)))
                    .isEqualTo("2");
            assertThat(single(
                            st,
                            "SELECT count(DISTINCT instance_id) FROM cagg_instance_1m WHERE service_name = '%s'"
                                    .formatted(service)))
                    .isEqualTo("2");
            // an average is computed at query time: sum / samples (spec 8.4 design notes)
            assertThat(single(st, """
                    SELECT round((sum(cpu_sum) / sum(samples))::numeric, 4) FROM cagg_service_5m
                    WHERE service_name = '%s' AND bucket = timestamptz '%s'""".formatted(service, from))).isEqualTo(single(st, """
                            SELECT round(avg(cpu_usage_pct)::numeric, 4) FROM telemetry_event
                            WHERE service_name = '%s' AND event_time < timestamptz '%s' + interval '5 minutes'""".formatted(service, from)));
        }
    }

    /** A replay into a compressed chunk is still ignored: the writer stays idempotent after compression. */
    @Test
    void replaysIntoACompressedChunkAreIgnored() throws Exception {
        String instance = "compressed-" + UUID.randomUUID().toString().substring(0, 8);
        Instant old = Instant.now().minus(Duration.ofDays(10)).truncatedTo(ChronoUnit.SECONDS);
        List<ObjectNode> events = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            events.add(scored(instance, old.plusSeconds(15L * i)));
        }
        events.forEach(this::send);
        producer.flush();
        assertThat(waitFor(() -> rows(instance) == 20, 30)).isTrue();
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            st.execute("""
                    SELECT compress_chunk(ch, if_not_compressed => true)
                    FROM show_chunks('telemetry_event', older_than => INTERVAL '7 days') AS ch""");
            assertThat(single(st, """
                    SELECT bool_and(is_compressed) FROM timescaledb_information.chunks
                    WHERE hypertable_name = 'telemetry_event' AND range_end <= now() - INTERVAL '7 days'
                      AND range_start <= timestamptz '%s' AND range_end > timestamptz '%s'""".formatted(old, old))).isEqualTo("t");
        }
        double duplicatesBefore = metric("analytics_rows_duplicate_total", "");
        events.subList(0, 5).forEach(this::send);
        producer.flush();
        assertThat(waitFor(() -> metric("analytics_rows_duplicate_total", "") - duplicatesBefore >= 5, 30))
                .isTrue();
        assertThat(rows(instance)).isEqualTo(20);
    }

    // ------------------------------------------------------------------ writing

    @Autowired
    org.springframework.core.env.Environment environment;

    /** FR-ANA-01: batches of up to 500 events or 200 ms, one commit per batch after the database commit. */
    @Test
    void writerBatchesAreThoseOfFrAna01() {
        assertThat(environment.getProperty("spring.kafka.consumer.max-poll-records"))
                .isEqualTo("500");
        assertThat(environment.getProperty("spring.kafka.consumer.fetch-max-wait"))
                .isEqualTo("200ms");
        assertThat(environment.getProperty("spring.kafka.listener.type")).isEqualTo("batch");
        assertThat(environment.getProperty("spring.kafka.listener.ack-mode")).isEqualTo("batch");
        assertThat(environment.getProperty("spring.kafka.consumer.enable-auto-commit"))
                .isEqualTo("false");
    }

    @Test
    void scoredEventsAreStoredOnceAndPoisonGoesToTheDlq(CapturedOutput output) throws Exception {
        String instance = "writer-" + UUID.randomUUID().toString().substring(0, 8);
        List<ObjectNode> events = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            events.add(scored(instance, Instant.now().minusSeconds(600 - i * 10L)));
        }
        events.forEach(this::send);
        events.subList(0, 10).forEach(this::send); // replayed copies, as after a crash
        producer.send(new ProducerRecord<>(TOPIC, instance, "{broken".getBytes()))
                .get();
        producer.flush();

        assertThat(waitFor(() -> rows(instance) == 50, 30))
                .as("50 rows, the 10 copies ignored")
                .isTrue();
        assertThat(waitFor(this::allCommitted, 30))
                .as("offsets committed after the database commit")
                .isTrue();
        Thread.sleep(1000);
        assertThat(rows(instance)).isEqualTo(50);

        // one row, column by column, against what was sent
        ObjectNode sent = events.get(7);
        try (Connection c = superuser();
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT * FROM telemetry_event WHERE event_id = '"
                        + sent.get("eventId").asText() + "'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getTimestamp("event_time").toInstant())
                    .isEqualTo(Instant.parse(sent.get("timestamp").asText()));
            assertThat(rs.getString("instance_id")).isEqualTo(instance);
            assertThat(rs.getString("service_name")).isEqualTo("checkout-api");
            assertThat(rs.getTimestamp("received_at").toInstant())
                    .isEqualTo(Instant.parse(sent.get("receivedAt").asText()));
            assertThat(rs.getTimestamp("scored_at").toInstant())
                    .isEqualTo(Instant.parse(sent.get("scoredAt").asText()));
            assertThat(rs.getFloat("cpu_usage_pct")).isEqualTo(62.4f);
            assertThat(rs.getLong("mem_limit_bytes")).isEqualTo(2_147_483_648L);
            assertThat(rs.getInt("active_threads")).isEqualTo(118);
            assertThat(rs.getFloat("anomaly_prob")).isEqualTo(0.0f);
            assertThat(rs.getBoolean("is_anomaly")).isFalse();
            assertThat(rs.getString("model_version")).isEqualTo("stub-0");
        }

        List<ConsumerRecord<byte[], byte[]>> dead = readTopic(DLQ, 1);
        assertThat(dead).hasSize(1);
        assertThat(new String(dead.get(0).value())).isEqualTo("{broken");
        assertThat(new String(dead.get(0).headers().lastHeader("dlq-error").value()))
                .contains("not JSON");
        assertThat(new String(
                        dead.get(0).headers().lastHeader("dlq-source-topic").value()))
                .isEqualTo(TOPIC);

        // spec 12.1: the poison record's WARN is a JSON line with service and version (ECS)
        String warn = output.getOut()
                .lines()
                .filter(l -> l.contains("poison record"))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no WARN line for the poison record"));
        JsonNode json = new ObjectMapper().readTree(warn);
        assertThat(json.at("/log/level").asText()).isEqualTo("WARN");
        assertThat(json.at("/service/name").asText()).isEqualTo("analytics-service");
        assertThat(json.at("/service/version").asText()).isEqualTo("0.1.0");
    }

    @Test
    void databaseOutageStopsCommitsAndNothingIsLost() throws Exception {
        assertThat(waitFor(this::allCommitted, 30)).isTrue();
        String instance = "outage-" + UUID.randomUUID().toString().substring(0, 8);
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            st.execute("ALTER TABLE telemetry_event RENAME TO telemetry_event_offline"); // inserts now fail
            try {
                for (int i = 0; i < 5; i++) {
                    send(scored(instance, Instant.now().minusSeconds(60 - i)));
                }
                producer.flush();
                Thread.sleep(4000); // several failed retries
                assertThat(uncommitted())
                        .as("nothing committed while the database fails")
                        .isEqualTo(5);
            } finally {
                st.execute("ALTER TABLE telemetry_event_offline RENAME TO telemetry_event");
            }
        }
        assertThat(waitFor(() -> rows(instance) == 5, 30))
                .as("the retried batch arrives once the table is back")
                .isTrue();
        assertThat(waitFor(this::allCommitted, 30)).isTrue();
    }

    // ------------------------------------------------------------------ observability

    /** Spec 12.2: rows inserted, replays skipped, batch duration, query latency, consumer lag at /metrics. */
    @Test
    void metricsCountRowsDuplicatesAndQueries() throws Exception {
        double insertedBefore = metric("analytics_rows_inserted_total", "");
        double duplicatesBefore = metric("analytics_rows_duplicate_total", "");
        double queriesBefore = metric("analytics_query_seconds_count", "query=\"q4_instance_raw\"");

        String instance = "metrics-" + UUID.randomUUID().toString().substring(0, 8);
        List<ObjectNode> events = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            events.add(scored(instance, Instant.now().minusSeconds(600 - i * 10L)));
        }
        events.forEach(this::send);
        producer.flush();
        assertThat(waitFor(() -> rows(instance) == 20, 30)).isTrue();
        events.subList(0, 5).forEach(this::send); // replays, skipped by ON CONFLICT DO NOTHING
        producer.flush(); // no poison here: the DLQ test counts the DLQ exactly
        assertThat(waitFor(() -> metric("analytics_rows_duplicate_total", "") - duplicatesBefore >= 5, 30))
                .isTrue();
        http.getForEntity(
                "/api/v1/analytics/instances/{id}/series?metric=cpuUsagePercent&from={from}&to={to}",
                JsonNode.class,
                instance,
                Instant.now().minusSeconds(3600).toString(),
                Instant.now().toString());

        assertThat(metric("analytics_rows_inserted_total", "") - insertedBefore).isEqualTo(20.0);
        assertThat(metric("analytics_rows_duplicate_total", "") - duplicatesBefore)
                .isEqualTo(5.0);
        assertThat(metric("analytics_query_seconds_count", "query=\"q4_instance_raw\"") - queriesBefore)
                .isEqualTo(1.0);
        assertThat(metricsText())
                .contains("analytics_insert_batch_seconds_count{outcome=\"success\",service=\"analytics-service\"}")
                .contains("kafka_consumer_fetch_manager_records_lag_max"); // consumer lag (spec 12.2)
    }

    String metricsText() {
        ResponseEntity<String> response = http.getForEntity("/metrics", String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        return response.getBody();
    }

    /** The value of the one series of {@code name} whose labels contain {@code label} (0 if absent). */
    double metric(String name, String label) {
        for (String line : metricsText().split("\n")) {
            if (line.startsWith(name + "{") && line.contains(label)) {
                return Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
            }
        }
        return 0;
    }

    // ------------------------------------------------------------------ query endpoint

    @Test
    void seriesEndpointReturnsThePointsInOrder() throws Exception {
        String instance = "query-" + UUID.randomUUID().toString().substring(0, 8);
        Instant base = Instant.now().truncatedTo(ChronoUnit.SECONDS).minusSeconds(3600);
        for (int i = 4; i >= 0; i--) { // sent in reverse order on purpose
            ObjectNode e = scored(instance, base.plusSeconds(15L * i));
            ((ObjectNode) e.get("metrics")).put("cpuUsagePercent", 10.0 + i);
            send(e);
        }
        producer.flush();
        assertThat(waitFor(() -> rows(instance) == 5, 30)).isTrue();

        ResponseEntity<JsonNode> response = http.getForEntity(
                "/api/v1/analytics/instances/{id}/series?metric=cpuUsagePercent&from={from}&to={to}",
                JsonNode.class,
                instance,
                base.toString(),
                base.plusSeconds(60).toString());
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = response.getBody();
        assertThat(body.get("instanceId").asText()).isEqualTo(instance);
        assertThat(body.get("truncated").asBoolean()).isFalse();
        JsonNode points = body.get("points");
        assertThat(points).hasSize(4); // 'to' is exclusive: the point at base+60s is outside
        for (int i = 0; i < 4; i++) {
            assertThat(Instant.parse(points.get(i).get("time").asText())).isEqualTo(base.plusSeconds(15L * i));
            assertThat(points.get(i).get("value").asDouble()).isEqualTo(10.0 + i);
            assertThat(points.get(i).get("anomalyProb").asDouble()).isZero();
            assertThat(points.get(i).get("isAnomaly").asBoolean()).isFalse();
        }
    }

    @Test
    void seriesEndpointStopsAt2000Points() throws Exception {
        String instance = "bulk-" + UUID.randomUUID().toString().substring(0, 8);
        // recent data: the 90-day retention job (V2) may drop older chunks at any time
        Instant base = Instant.now().truncatedTo(ChronoUnit.DAYS).minus(Duration.ofDays(3));
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            st.execute("""
                    INSERT INTO telemetry_event SELECT
                        timestamptz '%s' + n * interval '15 seconds', gen_random_uuid(), '%s', 'bulk-api', 'prod', 'eu-west-1',
                        now(), now(), n %% 100, 1, 2, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, false, false, 'stub-0'
                    FROM generate_series(0, 2099) AS n""".formatted(base, instance));
        }
        String url = "/api/v1/analytics/instances/{id}/series?metric=cpuUsagePercent&from={from}&to={to}";
        String from = base.toString();
        String to = base.plus(Duration.ofDays(1)).toString();
        JsonNode body = http.getForObject(url + "&granularity=raw", JsonNode.class, instance, from, to);
        assertThat(body.get("granularity").asText()).isEqualTo("raw");
        assertThat(body.get("points")).hasSize(2000);
        assertThat(body.get("truncated").asBoolean()).isTrue();
        // the cursor continues right after the last point: 2,100 rows in total, none twice
        JsonNode next = http.getForObject(
                url + "&granularity=raw&cursor={c}",
                JsonNode.class,
                instance,
                from,
                to,
                body.get("nextCursor").asText());
        assertThat(next.get("points")).hasSize(100);
        assertThat(next.get("truncated").asBoolean()).isFalse();
        assertThat(next.get("nextCursor").isNull()).isTrue();
        assertThat(Instant.parse(next.get("points").get(0).get("time").asText()))
                .isEqualTo(base.plusSeconds(15L * 2000));

        // auto: 5,760 raw points would not fit, so the 1-minute aggregate answers (2,100 samples / 4 = 525)
        refresh(base, base.plus(Duration.ofDays(1)));
        JsonNode auto = http.getForObject(url, JsonNode.class, instance, from, to);
        assertThat(auto.get("granularity").asText()).isEqualTo("1m");
        assertThat(auto.get("truncated").asBoolean()).isFalse();
        assertThat(auto.get("points")).hasSize(525);
        assertThat(auto.get("points").get(0).get("samples").asLong()).isEqualTo(4);
        // n % 100 for n = 0..3 -> average 1.5, maximum 3
        assertThat(auto.get("points").get(0).get("value").asDouble()).isEqualTo(1.5);
        assertThat(auto.get("points").get(0).get("max").asDouble()).isEqualTo(3.0);
        // a metric without aggregate stays raw and is truncated
        JsonNode bytes = http.getForObject(
                url.replace("cpuUsagePercent", "memoryUsedBytes"), JsonNode.class, instance, from, to);
        assertThat(bytes.get("granularity").asText()).isEqualTo("raw");
        assertThat(bytes.get("truncated").asBoolean()).isTrue();
    }

    private static void refresh(Instant from, Instant to) throws SQLException {
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            for (String view : List.of("cagg_service_1m", "cagg_instance_1m", "cagg_service_5m", "cagg_service_1h")) {
                st.execute("CALL refresh_continuous_aggregate('%s', '%s', '%s')".formatted(view, from, to));
            }
        }
    }

    @Autowired
    JdbcTemplate jdbc;

    /**
     * Baseline B1 (spec 13.3) must answer exactly what the optimised path answers, or the week-14 comparison
     * compares different work. Both run here on the same rows (the naive SQL works on the hypertable too); only
     * float rounding of the aggregates' real sums may differ.
     */
    @Test
    void naiveAndOptimisedQueriesGiveTheSameAnswers() throws Exception {
        String service = "modes-" + UUID.randomUUID().toString().substring(0, 8);
        // 24 h of two instances, ending 6 h ago: no other test writes there, and the aggregates are refreshed
        Instant base = Instant.now().truncatedTo(ChronoUnit.HOURS).minus(Duration.ofHours(30));
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            st.execute("""
                    INSERT INTO telemetry_event SELECT
                        timestamptz '%1$s' + (n / 2) * interval '15 seconds', gen_random_uuid(), '%2$s-0' || (n %% 2),
                        '%2$s', 'prod', 'eu-west-1', now(), now(), (n * 7) %% 97 + 0.25, 400 + n %% 100, 1000,
                        0, 0, 0, 0, 10 + n %% 13, 1, (n %% 11) * 0.7, 80 + (n * 13) %% 900, 0,
                        ((n * 31) %% 100) / 100.0, (n * 31) %% 100 >= 97, false, 'model-modes'
                    FROM generate_series(0, 11519) AS n""".formatted(base, service));
        }
        refresh(base, base.plus(Duration.ofHours(24)));
        Queries optimised = new OptimisedQueries(jdbc, new SimpleMeterRegistry());
        Queries naive = new NaiveQueries(jdbc, new SimpleMeterRegistry());
        Instant from = base.plus(Duration.ofMinutes(10)).plusSeconds(7); // unaligned on purpose
        Instant to = base.plus(Duration.ofHours(20)).plusSeconds(20);

        for (AggregateMetric metric : AggregateMetric.values()) {
            for (Granularity g : List.of(Granularity.MINUTE, Granularity.FIVE_MINUTES, Granularity.HOUR)) {
                List<Queries.Bucket> a = optimised.serviceSeries(service, metric, from, to, g);
                List<Queries.Bucket> b = naive.serviceSeries(service, metric, from, to, g);
                assertThat(a).as("%s %s", metric, g).hasSameSizeAs(b).hasSize((int) g.points(from, to));
                for (int i = 0; i < a.size(); i++) {
                    assertThat(a.get(i).time()).isEqualTo(b.get(i).time());
                    assertThat(a.get(i).samples()).isEqualTo(b.get(i).samples());
                    assertThat(a.get(i).value())
                            .isCloseTo(b.get(i).value(), within(b.get(i).value()));
                    assertThat(a.get(i).max() == null).isEqualTo(b.get(i).max() == null);
                    if (a.get(i).max() != null) {
                        assertThat(a.get(i).max()).isEqualTo(b.get(i).max());
                    }
                }
            }
        }
        for (AggregateMetric metric : List.of(AggregateMetric.CPU, AggregateMetric.ERROR_RATE)) {
            List<Queries.Point> a = optimised.instanceMinutes(service + "-01", metric, from, to);
            List<Queries.Point> b = naive.instanceMinutes(service + "-01", metric, from, to);
            assertThat(a).hasSameSizeAs(b).isNotEmpty();
            for (int i = 0; i < a.size(); i++) {
                assertThat(a.get(i).time()).isEqualTo(b.get(i).time());
                assertThat(a.get(i).value())
                        .isCloseTo(b.get(i).value(), within(b.get(i).value()));
                assertThat(a.get(i).anomalyProb()).isEqualTo(b.get(i).anomalyProb());
                assertThat(a.get(i).isAnomaly()).isEqualTo(b.get(i).isAnomaly());
            }
        }
        for (String filter : new String[] {service, null}) {
            List<Queries.AnomalyCount> a = optimised.anomalyCounts(from, to, filter, Granularity.HOUR);
            assertThat(a).isEqualTo(naive.anomalyCounts(from, to, filter, Granularity.HOUR));
            assertThat(a.stream().mapToLong(Queries.AnomalyCount::anomalies).sum())
                    .isPositive();
        }
        Instant topFrom = base.plus(Duration.ofHours(1));
        Instant topTo = base.plus(Duration.ofHours(5));
        for (AggregateMetric metric : List.of(AggregateMetric.CPU, AggregateMetric.LATENCY)) {
            assertThat(optimised.top(metric, topFrom, topTo, 10))
                    .isEqualTo(naive.top(metric, topFrom, topTo, 10))
                    .hasSize(2);
        }
        Instant totalsFrom = base.plus(Duration.ofHours(1)).plusSeconds(30);
        Instant totalsTo = base.plus(Duration.ofHours(3));
        Queries.Totals totals = optimised.totals(totalsFrom, totalsTo);
        assertThat(totals).isEqualTo(naive.totals(totalsFrom, totalsTo));
        // whole minutes from 01:00 (the window's start is floored) to 03:00, 8 samples per minute
        assertThat(totals.events()).isEqualTo(120 * 8);
        assertThat(totals.activeModel()).isEqualTo("model-modes");
    }

    private static org.assertj.core.data.Offset<Double> within(double reference) {
        return org.assertj.core.data.Offset.offset(Math.max(1e-9, Math.abs(reference) * 1e-5));
    }

    /** B1's physical design (spec 13.3): a plain table with its primary key, nothing else. */
    @Test
    void b1MigrationBuildsAPlainTableWithThePrimaryKeyOnly() throws Exception {
        String url = analyticsDbUrl().replace("/analytics_db", "/analytics_b1_db");
        Flyway.configure()
                .dataSource(url, "analytics", "analytics_test")
                .locations("classpath:db/b1")
                .load()
                .migrate();
        try (Connection c = DriverManager.getConnection(url, "postgres", SUPER_PASSWORD);
                Statement st = c.createStatement()) {
            assertThat(single(st, "SELECT tableowner FROM pg_tables WHERE tablename = 'telemetry_event'"))
                    .isEqualTo("analytics");
            assertThat(single(st, "SELECT count(*) FROM timescaledb_information.hypertables"))
                    .isEqualTo("0");
            assertThat(single(
                            st,
                            "SELECT string_agg(indexname, ',') FROM pg_indexes WHERE tablename = 'telemetry_event'"))
                    .isEqualTo("telemetry_event_pkey");
            assertThat(single(
                            st,
                            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' "
                                    + "AND table_name = 'telemetry_event'"))
                    .isEqualTo("24");
            assertThat(single(st, "SELECT count(*) FROM timescaledb_information.continuous_aggregates"))
                    .isEqualTo("0");
        }
    }

    /** The other endpoints of spec 8.2 over live data, through HTTP (optimised mode, system clock). */
    @Test
    void fleetSummaryTopAndAnomalyEndpoints() throws Exception {
        String service = "live-" + UUID.randomUUID().toString().substring(0, 8);
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant start = now.minusSeconds(4 * 60);
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            // 16 samples of one instance over the last 4 minutes; samples 3, 7, 11, 15 anomalous, one huge latency
            st.execute("""
                    INSERT INTO telemetry_event SELECT
                        timestamptz '%1$s' + n * interval '15 seconds', gen_random_uuid(), '%2$s-01', '%2$s', 'prod',
                        'eu-west-1', now(), now(), 20, 1, 2, 0, 0, 0, 0, 1, 0, 0.5,
                        CASE WHEN n = 5 THEN 999999 ELSE 100 END, 0, 0.1, n %% 4 = 3, false, 'model-live'
                    FROM generate_series(0, 15) AS n""".formatted(start, service));
        }
        // the window must hold at least one whole bucket of every view, the 1-hour one included
        Instant hour = now.truncatedTo(ChronoUnit.HOURS);
        refresh(hour.minus(Duration.ofHours(1)), hour.plus(Duration.ofHours(1)));

        JsonNode fleet = http.getForObject("/api/v1/analytics/services", JsonNode.class);
        JsonNode entry = null;
        for (JsonNode s : fleet.get("services")) {
            if (s.get("service").asText().equals(service)) {
                entry = s;
            }
        }
        assertThat(entry).as("service in the fleet overview").isNotNull();
        assertThat(entry.get("instances").asLong()).isEqualTo(1);
        assertThat(entry.get("samples").asLong()).isEqualTo(16);
        assertThat(entry.get("anomalies").asLong()).isEqualTo(4); // n = 3, 7, 11, 15
        assertThat(entry.get("health").asText()).isEqualTo("ANOMALOUS");

        JsonNode summary = http.getForObject("/api/v1/analytics/summary?window=15m", JsonNode.class);
        assertThat(summary.get("events").asLong()).isGreaterThanOrEqualTo(16);
        assertThat(summary.get("anomalies").asLong()).isGreaterThanOrEqualTo(4);
        assertThat(summary.get("activeModel").isNull()).isFalse();

        JsonNode top = http.getForObject("/api/v1/analytics/top?metric=httpLatencyP95Ms&n=3&window=1h", JsonNode.class);
        assertThat(top.get("instances").get(0).get("instanceId").asText()).isEqualTo(service + "-01");
        assertThat(top.get("instances").get(0).get("max").asDouble()).isEqualTo(999999.0);

        String feed = "/api/v1/analytics/anomalies?from={f}&to={t}&service={s}&limit=3";
        String f = start.minusSeconds(1).toString();
        String t = now.plusSeconds(60).toString();
        JsonNode page1 = http.getForObject(feed, JsonNode.class, f, t, service);
        assertThat(page1.get("items")).hasSize(3);
        assertThat(Instant.parse(page1.get("items").get(0).get("time").asText()))
                .isEqualTo(start.plusSeconds(15 * 15)); // newest first
        JsonNode page2 = http.getForObject(
                feed + "&cursor={c}",
                JsonNode.class,
                f,
                t,
                service,
                page1.get("nextCursor").asText());
        assertThat(page2.get("items")).hasSize(1);
        assertThat(Instant.parse(page2.get("items").get(0).get("time").asText()))
                .isEqualTo(start.plusSeconds(3 * 15));
        assertThat(page2.get("nextCursor").isNull()).isTrue();

        JsonNode counts = http.getForObject(
                "/api/v1/analytics/anomalies?from={f}&to={t}&service={s}&bucket=1h", JsonNode.class, f, t, service);
        long anomalies = 0;
        for (JsonNode bucket : counts.get("counts")) {
            anomalies += bucket.get("anomalies").asLong();
        }
        assertThat(anomalies).isEqualTo(4);
    }

    /** FR-ANA-06: a strong ETag, and 304 without a body when the client already has it. */
    @Test
    void responsesCarryAnEtagAndAnswer304() {
        String url = "/api/v1/analytics/services/etag-api/series?metric=cpuUsagePercent"
                + "&from=2026-10-14T00:00:00Z&to=2026-10-14T01:00:00Z";
        ResponseEntity<String> first = http.getForEntity(url, String.class);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        String etag = first.getHeaders().getETag();
        assertThat(etag).isNotNull().doesNotStartWith("W/");
        HttpHeaders headers = new HttpHeaders();
        headers.setIfNoneMatch(etag);
        ResponseEntity<String> second = http.exchange(url, HttpMethod.GET, new HttpEntity<>(headers), String.class);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.NOT_MODIFIED);
        assertThat(second.getBody()).isNull();
    }

    @Test
    void badQueriesOfTheNewEndpointsAre400() {
        assertBadRequest(
                http.getForEntity(
                        "/api/v1/analytics/services/x/series?metric=cpuUsagePercent&from=2026-10-01T00:00:00Z"
                                + "&to=2026-10-31T00:00:00Z&granularity=1m",
                        JsonNode.class),
                "points");
        assertBadRequest(
                http.getForEntity(
                        "/api/v1/analytics/services/x/series?metric=memoryUsedBytes&from=2026-10-01T00:00:00Z"
                                + "&to=2026-10-02T00:00:00Z",
                        JsonNode.class),
                "unknown metric");
        assertBadRequest(
                http.getForEntity(
                        "/api/v1/analytics/anomalies?from=2026-10-01T00:00:00Z&to=2026-10-02T00:00:00Z&limit=501",
                        JsonNode.class),
                "limit");
        assertBadRequest(http.getForEntity("/api/v1/analytics/top?metric=memoryUsageRatio", JsonNode.class), "metric");
        assertBadRequest(http.getForEntity("/api/v1/analytics/summary?window=2d", JsonNode.class), "window");
        assertBadRequest(
                http.getForEntity(
                        "/api/v1/analytics/instances/x-01/series?metric=cpuUsagePercent&from=2026-10-01T00:00:00Z"
                                + "&to=2026-10-02T00:00:00Z&granularity=raw&cursor=bm9wZQ",
                        JsonNode.class),
                "cursor");
    }

    @Test
    void badQueriesAre400ProblemDetails() {
        String url = "/api/v1/analytics/instances/{id}/series?metric={m}&from={f}&to={t}";
        String f = "2026-10-14T00:00:00Z";
        String t = "2026-10-14T01:00:00Z";
        assertBadRequest(
                http.getForEntity(url, JsonNode.class, "x-01", "cpu; DROP TABLE telemetry_event", f, t),
                "unknown metric");
        assertBadRequest(http.getForEntity(url, JsonNode.class, "bad id!", "cpuUsagePercent", f, t), "instanceId");
        assertBadRequest(http.getForEntity(url, JsonNode.class, "x-01", "cpuUsagePercent", t, f), "after");
        assertBadRequest(http.getForEntity(url, JsonNode.class, "x-01", "cpuUsagePercent", "yesterday", t), "RFC 3339");
        assertBadRequest(
                http.getForEntity(url, JsonNode.class, "x-01", "cpuUsagePercent", "2026-01-01T00:00:00Z", t),
                "at most");
        assertBadRequest(
                http.getForEntity("/api/v1/analytics/instances/x-01/series?metric=cpuUsagePercent", JsonNode.class),
                "from");
    }

    @Test
    void healthProbesIncludeTheDatabase() {
        assertThat(http.getForObject("/health/live", JsonNode.class)
                        .get("status")
                        .asText())
                .isEqualTo("UP");
        JsonNode ready = http.getForObject("/health/ready", JsonNode.class);
        assertThat(ready.get("status").asText()).isEqualTo("UP");
    }

    // ------------------------------------------------------------------ helpers

    private static void assertBadRequest(ResponseEntity<JsonNode> response, String detailPart) {
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getHeaders().getContentType().toString()).startsWith("application/problem+json");
        assertThat(response.getBody().get("detail").asText()).contains(detailPart);
    }

    /** The contract example with a fresh eventId, the given instance and timestamp. */
    static ObjectNode scored(String instance, Instant timestamp) {
        ObjectNode e = ScoredEventParserTest.example();
        e.put("eventId", UUID.randomUUID().toString());
        e.put("timestamp", timestamp.truncatedTo(ChronoUnit.MILLIS).toString());
        e.put(
                "receivedAt",
                timestamp.plusSeconds(2).truncatedTo(ChronoUnit.MILLIS).toString());
        e.put(
                "scoredAt",
                timestamp.plusSeconds(3).truncatedTo(ChronoUnit.MILLIS).toString());
        ((ObjectNode) e.get("resource")).put("instanceId", instance);
        return e;
    }

    private void send(ObjectNode event) {
        producer.send(new ProducerRecord<>(
                TOPIC, event.get("resource").get("instanceId").asText(), ScoredEventParserTest.bytes(event)));
    }

    private static String analyticsDbUrl() {
        return "jdbc:postgresql://" + DB.getHost() + ":" + DB.getMappedPort(5432) + "/analytics_db";
    }

    private static Connection superuser() throws SQLException {
        return DriverManager.getConnection(analyticsDbUrl(), "postgres", SUPER_PASSWORD);
    }

    private static String single(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private long rows(String instance) {
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            return Long.parseLong(
                    single(st, "SELECT count(*) FROM telemetry_event WHERE instance_id = '" + instance + "'"));
        } catch (SQLException e) {
            return -1; // e.g. while the table is renamed
        }
    }

    private static AdminClient admin() {
        return AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
    }

    /** Records in the topic that the analytics-writer group has not committed yet. */
    private long uncommitted() {
        try (AdminClient admin = admin()) {
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            for (int p = 0; p < 12; p++) {
                request.put(new TopicPartition(TOPIC, p), OffsetSpec.latest());
            }
            long end = admin.listOffsets(request).all().get().values().stream()
                    .mapToLong(o -> o.offset())
                    .sum();
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get();
            long done = committed.values().stream()
                    .filter(o -> o != null)
                    .mapToLong(OffsetAndMetadata::offset)
                    .sum();
            return end - done;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private boolean allCommitted() {
        return uncommitted() == 0;
    }

    private static List<ConsumerRecord<byte[], byte[]>> readTopic(String topic, int expected) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(p)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(out::add);
            }
        }
        return out;
    }

    private static boolean waitFor(BooleanSupplier condition, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(250);
        }
        return false;
    }
}
