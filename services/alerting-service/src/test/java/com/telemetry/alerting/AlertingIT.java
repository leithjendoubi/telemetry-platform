package com.telemetry.alerting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * The whole alerting service against a real Kafka and a real PostgreSQL (the compose images; the database is made by
 * the real init script, so the service connects as in compose: alerting_db, role alerting). Covers AT-06 and AT-07
 * (spec 13.6), FR-ALR-01..07: idempotency, outbox, webhook with retry, SSE with resume, problem details.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureObservability
@Testcontainers
class AlertingIT {

    static final String EPISODES = "anomaly.episode.v1";
    static final String DLQ = "anomaly.episode.v1.dlq";
    static final String STATE_CHANGED = "alert.state-changed.v1";
    static final String FEEDBACK = "feedback.label.v1";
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
                    "INGESTION_DB_USER", "ingestion",
                    "INGESTION_DB_PASSWORD", "ingestion_test",
                    "ANALYTICS_DB_USER", "analytics",
                    "ANALYTICS_DB_PASSWORD", "analytics_test",
                    "ALERTING_DB_USER", "alerting",
                    "ALERTING_DB_PASSWORD", "alerting_test"))
            .withCopyFileToContainer(
                    MountableFile.forClasspathResource("init-db/01-create-databases.sh", 0755),
                    "/docker-entrypoint-initdb.d/01-create-databases.sh");

    /** Webhook receiver: records every body; answers 500 while {@code failures} > 0. */
    static final HttpServer SINK;

    static final List<String> RECEIVED = new CopyOnWriteArrayList<>();
    static final AtomicInteger FAILURES = new AtomicInteger();

    static {
        try {
            SINK = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        SINK.createContext("/hook", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            int status = FAILURES.getAndUpdate(n -> Math.max(0, n - 1)) > 0 ? 500 : 204;
            if (status == 204) {
                RECEIVED.add(body);
            }
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        SINK.start();
    }

    static KafkaProducer<String, byte[]> producer;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", AlertingIT::dbUrl);
        registry.add("spring.datasource.username", () -> "alerting");
        registry.add("spring.datasource.password", () -> "alerting_test");
        registry.add("alerting.kafka.retry-interval-ms", () -> "500");
        registry.add(
                "alerting.webhook.url",
                () -> "http://127.0.0.1:" + SINK.getAddress().getPort() + "/hook");
        registry.add("alerting.webhook.poll-interval-ms", () -> "200");
    }

    @BeforeAll
    static void createTopics() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(
                            new NewTopic(EPISODES, 3, (short) 1),
                            new NewTopic(DLQ, 1, (short) 1),
                            new NewTopic(STATE_CHANGED, 3, (short) 1),
                            new NewTopic(FEEDBACK, 3, (short) 1)))
                    .all()
                    .get();
        }
        producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
    }

    @AfterAll
    static void close() {
        producer.close();
        SINK.stop(0);
    }

    @Autowired
    TestRestTemplate http;

    @LocalServerPort
    int port;

    // ------------------------------------------------------------------ AT-06

    /** AT-06: an operator marks an alert as a false positive; state, timeline and feedback.label.v1 show it. */
    @Test
    void at06FalsePositiveUpdatesStateTimelineAndFeedback() throws Exception {
        String instance = "fraud-api-03";
        UUID episode = UUID.randomUUID();
        Instant produced = Instant.now();
        send(episode(episode, "OPENED", instance, Instant.now().minusSeconds(60), Instant.now(), null, 0.7));

        JsonNode alert = awaitAlert(episode, Duration.ofSeconds(5)); // AT-05's "visible within 5 s" on this path
        assertThat(Duration.between(produced, Instant.now())).isLessThan(Duration.ofSeconds(5));
        String id = alert.get("alertId").asText();
        assertThat(alert.get("state").asText()).isEqualTo("OPEN");

        ResponseEntity<String> fp = post(
                "/api/v1/alerts/" + id + "/override",
                "{\"type\":\"FALSE_POSITIVE\",\"reason\":\"planned load test\"}",
                "jane");
        assertThat(fp.getStatusCode().value()).isEqualTo(200);
        JsonNode detail = json(fp.getBody());
        assertThat(detail.get("state").asText()).isEqualTo("FALSE_POSITIVE");
        JsonNode timeline = detail.get("timeline");
        assertThat(timeline).hasSize(2);
        assertThat(timeline.get(1).get("eventType").asText()).isEqualTo("AlertMarkedFalsePositive");
        assertThat(timeline.get(1).get("actor").asText()).isEqualTo("jane");
        assertThat(timeline.get(1).get("reason").asText()).isEqualTo("planned load test");

        ConsumerRecord<String, String> label =
                awaitRecord(FEEDBACK, r -> r.value().contains(id));
        assertThat(label.key()).isEqualTo(instance);
        assertThat(Contracts.errors("feedback-label.1.0.json", label.value())).isEmpty();
        JsonNode l = json(label.value());
        assertThat(l.get("label").asInt()).isZero();
        assertThat(l.get("actorRole").asText()).isEqualTo("OPERATOR");
        assertThat(header(label, "event-type")).isEqualTo("FeedbackLabelCreated");
        assertThat(header(label, "schema-version")).isEqualTo("1.0");

        List<ConsumerRecord<String, String>> changes =
                awaitRecords(STATE_CHANGED, r -> r.key().equals(id), 2);
        assertThat(changes)
                .extracting(r -> json(r.value()).get("eventType").asText())
                .containsExactly("AlertRaised", "AlertMarkedFalsePositive");
        for (ConsumerRecord<String, String> r : changes) {
            assertThat(Contracts.errors("alert-state-changed.1.0.json", r.value()))
                    .isEmpty();
        }

        // a final state: further commands are 409 problem details
        ResponseEntity<String> again = post("/api/v1/alerts/" + id + "/acknowledge", null, "jane");
        assertThat(again.getStatusCode().value()).isEqualTo(409);
        assertThat(again.getHeaders().getContentType()).hasToString("application/problem+json");
        await(
                () -> scalar("select count(*) from outbox where published_at is null")
                        .equals("0"),
                Duration.ofSeconds(10));
    }

    // ------------------------------------------------------------------ AT-07

    /** AT-07: a suppression rule stores new alerts SUPPRESSED, not notified; after its expiry alerts are OPEN again. */
    @Test
    void at07SuppressionStoresSuppressedWithoutNotificationAndExpires() throws Exception {
        ResponseEntity<String> created = post(
                "/api/v1/suppressions",
                "{\"scopeType\":\"SERVICE\",\"scopeValue\":\"ledger-api\",\"ttlMinutes\":15,\"reason\":\"deploy window\"}",
                "jane");
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        String ruleId = json(created.getBody()).get("ruleId").asText();
        assertThat(created.getHeaders().getLocation()).hasToString("/api/v1/suppressions/" + ruleId);

        UUID suppressed = UUID.randomUUID();
        send(episode(suppressed, "OPENED", "ledger-api-01", Instant.now(), Instant.now(), null, 0.8));
        JsonNode a = awaitAlert(suppressed, Duration.ofSeconds(10));
        assertThat(a.get("state").asText()).isEqualTo("SUPPRESSED");
        String suppressedId = a.get("alertId").asText();

        // the rule's time runs out (here: it was created an hour ago with a one-hour TTL)
        superuserUpdate("update suppression_rule set created_at = now() - interval '1 hour',"
                + " expires_at = now() - interval '1 second' where id = '" + ruleId + "'");
        JsonNode rules = json(http.getForObject("/api/v1/suppressions?active=false", String.class));
        assertThat(rules.findValuesAsText("ruleId")).contains(ruleId);

        UUID open = UUID.randomUUID();
        send(episode(open, "OPENED", "ledger-api-02", Instant.now(), Instant.now(), null, 0.8));
        JsonNode b = awaitAlert(open, Duration.ofSeconds(10));
        assertThat(b.get("state").asText()).isEqualTo("OPEN");
        String openId = b.get("alertId").asText();
        await(() -> RECEIVED.stream().anyMatch(body -> body.contains(openId)), Duration.ofSeconds(10));
        assertThat(RECEIVED).noneMatch(body -> body.contains(suppressedId));
        JsonNode slack = json(
                RECEIVED.stream().filter(x -> x.contains(openId)).findFirst().orElseThrow());
        assertThat(slack.get("text").asText()).contains("ledger-api-02");
        assertThat(scalar("select count(*) from notification where alert_id = '" + suppressedId + "'"))
                .isEqualTo("0");
    }

    // ------------------------------------------------------------------ FR-ALR-01

    @Test
    void episodeRecordsAreAppliedOnceEvenWhenRedelivered() throws Exception {
        UUID episode = UUID.randomUUID();
        Instant opened = Instant.now().minusSeconds(600).truncatedTo(ChronoUnit.MILLIS);
        ObjectNode open = episode(episode, "OPENED", "billing-api-05", opened, opened, null, 0.7);
        send(open);
        send(open);
        send(episode(episode, "UPDATED", "billing-api-05", opened, opened.plusSeconds(240), null, 0.99));
        ObjectNode close = episode(
                episode, "CLOSED", "billing-api-05", opened, opened.plusSeconds(300), opened.plusSeconds(300), 0.99);
        send(close);
        send(close);
        await(() -> "RESOLVED".equals(stateOf(episode)), Duration.ofSeconds(10));
        Thread.sleep(1000); // let the duplicates arrive
        assertThat(scalar("select count(*) from alert where episode_id = '" + episode + "'"))
                .isEqualTo("1");
        JsonNode detail = json(http.getForObject(
                "/api/v1/alerts/"
                        + awaitAlert(episode, Duration.ofSeconds(1))
                                .get("alertId")
                                .asText(),
                String.class));
        assertThat(detail.get("severity").asText()).isEqualTo("CRITICAL"); // 0.99 and 5 minutes
        assertThat(detail.get("closedAt").asText())
                .isEqualTo(opened.plusSeconds(300).toString());
        assertThat(detail.get("timeline").findValuesAsText("eventType"))
                .containsExactly("AlertRaised", "AlertEpisodeUpdated", "AlertResolved");
    }

    @Test
    void aNewEpisodeOfTheSameInstanceResolvesTheOldAlert() throws Exception {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        Instant t = Instant.now().minusSeconds(3600);
        send(episode(first, "OPENED", "search-api-02", t, t, null, 0.6));
        awaitAlert(first, Duration.ofSeconds(10));
        send(episode(second, "OPENED", "search-api-02", t.plusSeconds(1800), t.plusSeconds(1800), null, 0.6));
        awaitAlert(second, Duration.ofSeconds(10));
        await(() -> "RESOLVED".equals(stateOf(first)), Duration.ofSeconds(10));
        assertThat(stateOf(second)).isEqualTo("OPEN");
    }

    @Test
    void contractViolationsGoToTheDeadLetterTopicAndTheConsumerGoesOn() throws Exception {
        producer.send(new ProducerRecord<>(EPISODES, "x", "{\"type\":\"OPENED\"}".getBytes(StandardCharsets.UTF_8)))
                .get();
        UUID after = UUID.randomUUID();
        send(episode(after, "OPENED", "media-api-01", Instant.now(), Instant.now(), null, 0.6));
        awaitAlert(after, Duration.ofSeconds(10));
        ConsumerRecord<String, String> dead = awaitRecord(DLQ, r -> r.key().equals("x"));
        assertThat(header(dead, "dlq-error")).contains("anomaly-episode");
        assertThat(header(dead, "dlq-source-topic")).isEqualTo(EPISODES);
    }

    // ------------------------------------------------------------------ FR-ALR-06

    @Test
    void webhookIsRetriedWithBackoffUntilItIsAccepted() throws Exception {
        FAILURES.set(2);
        UUID episode = UUID.randomUUID();
        send(episode(episode, "OPENED", "notify-api-01", Instant.now(), Instant.now(), null, 0.6));
        String id = awaitAlert(episode, Duration.ofSeconds(10)).get("alertId").asText();
        await(() -> RECEIVED.stream().anyMatch(b -> b.contains(id)), Duration.ofSeconds(15)); // 1 s + 2 s backoff
        assertThat(scalar("select attempts || ' ' || (sent_at is not null) from notification where alert_id = '" + id
                        + "'"))
                .isEqualTo("3 true");
    }

    // ------------------------------------------------------------------ FR-ALR-07

    @Test
    void streamSendsTimelineEntriesAndResumesFromLastEventId() throws Exception {
        BlockingQueue<String> lines = new LinkedBlockingQueue<>();
        HttpClient client = HttpClient.newHttpClient();
        InputStream body = client.send(
                        HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/alerts/stream"))
                                .header("Accept", "text/event-stream")
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream())
                .body();
        Thread reader = Thread.ofVirtual().start(() -> readLines(body, lines));

        UUID episode = UUID.randomUUID();
        send(episode(episode, "OPENED", "stream-api-01", Instant.now(), Instant.now(), null, 0.6));
        List<String> event = nextEvent(lines, Duration.ofSeconds(10));
        assertThat(event).contains("event:alert");
        long firstId = Long.parseLong(event.stream()
                .filter(l -> l.startsWith("id:"))
                .findFirst()
                .orElseThrow()
                .substring(3));
        String data = event.stream()
                .filter(l -> l.startsWith("data:"))
                .findFirst()
                .orElseThrow()
                .substring(5);
        assertThat(Contracts.errors("alert-state-changed.1.0.json", data)).isEmpty();
        String alertId = json(data).get("alertId").asText();
        body.close();
        reader.join(2000);

        // while disconnected: the alert is acknowledged
        assertThat(post("/api/v1/alerts/" + alertId + "/acknowledge", null, "jane")
                        .getStatusCode()
                        .value())
                .isEqualTo(200);
        Thread.sleep(600); // the stream has moved past the new entry

        BlockingQueue<String> resumed = new LinkedBlockingQueue<>();
        InputStream body2 = client.send(
                        HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/alerts/stream"))
                                .header("Last-Event-ID", Long.toString(firstId))
                                .build(),
                        HttpResponse.BodyHandlers.ofInputStream())
                .body();
        Thread.ofVirtual().start(() -> readLines(body2, resumed));
        List<String> missed = nextEvent(resumed, Duration.ofSeconds(5));
        assertThat(missed).contains("id:" + (firstId + 1));
        assertThat(String.join("\n", missed)).contains("AlertAcknowledged").contains(alertId);
        body2.close();
    }

    // ------------------------------------------------------------------ API details

    @Test
    void invalidRequestsAreProblemDetails() {
        assertThat(http.getForEntity("/api/v1/alerts/" + UUID.randomUUID(), String.class)
                        .getStatusCode()
                        .value())
                .isEqualTo(404);
        assertThat(http.getForEntity("/api/v1/alerts?state=CLOSED", String.class)
                        .getStatusCode()
                        .value())
                .isEqualTo(400);
        assertThat(http.getForEntity("/api/v1/alerts?limit=500", String.class)
                        .getStatusCode()
                        .value())
                .isEqualTo(400);
        assertThat(http.getForEntity("/api/v1/alerts?cursor=nonsense", String.class)
                        .getStatusCode()
                        .value())
                .isEqualTo(400);
        ResponseEntity<String> ttl = post(
                "/api/v1/suppressions",
                "{\"scopeType\":\"SERVICE\",\"scopeValue\":\"a-api\",\"ttlMinutes\":10,\"reason\":\"too short\"}",
                "jane");
        assertThat(ttl.getStatusCode().value()).isEqualTo(400);
        assertThat(ttl.getHeaders().getContentType()).hasToString("application/problem+json");
        ResponseEntity<String> unknownField = post(
                "/api/v1/suppressions",
                "{\"scopeType\":\"SERVICE\",\"scopeValue\":\"a-api\",\"ttlMinutes\":60,\"reason\":\"fine\","
                        + "\"extra\":1}",
                "jane");
        assertThat(unknownField.getStatusCode().value()).isEqualTo(400);
        ResponseEntity<String> badActor = post(
                "/api/v1/suppressions",
                "{\"scopeType\":\"SERVICE\",\"scopeValue\":\"a-api\",\"ttlMinutes\":60,\"reason\":\"fine\"}",
                "jane doe");
        assertThat(badActor.getStatusCode().value()).isEqualTo(400);
    }

    @Test
    void shortReasonIsRefusedAndTheAlertStaysOpen() throws Exception {
        UUID episode = UUID.randomUUID();
        send(episode(episode, "OPENED", "reason-api-01", Instant.now(), Instant.now(), null, 0.6));
        String id = awaitAlert(episode, Duration.ofSeconds(10)).get("alertId").asText();
        ResponseEntity<String> r =
                post("/api/v1/alerts/" + id + "/override", "{\"type\":\"FALSE_POSITIVE\",\"reason\":\"oops\"}", "jane");
        assertThat(r.getStatusCode().value()).isEqualTo(400);
        assertThat(stateOf(episode)).isEqualTo("OPEN");
    }

    @Test
    void listIsPagedWithACursor() throws Exception {
        for (int i = 0; i < 3; i++) {
            UUID e = UUID.randomUUID();
            send(episode(e, "OPENED", "paging-api-0" + i, Instant.now(), Instant.now(), null, 0.6));
            awaitAlert(e, Duration.ofSeconds(10));
        }
        JsonNode first = json(http.getForObject("/api/v1/alerts?service=paging-api&limit=2", String.class));
        assertThat(first.get("items")).hasSize(2);
        String cursor = first.get("nextCursor").asText();
        JsonNode second =
                json(http.getForObject("/api/v1/alerts?service=paging-api&limit=2&cursor=" + cursor, String.class));
        assertThat(second.get("items")).hasSize(1);
        assertThat(second.get("nextCursor").isNull()).isTrue();
        List<String> all = new ArrayList<>(first.get("items").findValuesAsText("alertId"));
        all.addAll(second.get("items").findValuesAsText("alertId"));
        assertThat(all).doesNotHaveDuplicates().hasSize(3);
    }

    @Test
    void timelineIsAppendOnlyAndOwnedByTheAlertingRole() throws Exception {
        UUID episode = UUID.randomUUID();
        send(episode(episode, "OPENED", "audit-api-01", Instant.now(), Instant.now(), null, 0.6));
        awaitAlert(episode, Duration.ofSeconds(10));
        assertThat(scalar("select tableowner from pg_tables where tablename = 'alert_event'"))
                .isEqualTo("alerting");
        assertThatThrownBy(() -> superuserUpdate("update alert_event set actor = 'mallory'"))
                .hasMessageContaining("append-only");
        assertThatThrownBy(() -> superuserUpdate("delete from alert_event")).hasMessageContaining("append-only");
    }

    @Test
    void metricsShowTheOutboxAndTheRaiseDelay() {
        String metrics = http.getForObject("/metrics", String.class);
        assertThat(metrics)
                .contains("alerting_outbox_pending")
                .contains("alerting_outbox_oldest_age_seconds")
                .contains("alerting_sse_connections")
                .contains("alerting_raise_delay");
    }

    // ------------------------------------------------------------------ helpers

    static ObjectNode episode(
            UUID id, String type, String instance, Instant openedAt, Instant eventTime, Instant closedAt, double peak) {
        ObjectNode e = (ObjectNode) Contracts.example("anomaly-episode.json");
        e.put("episodeId", id.toString());
        e.put("type", type);
        ObjectNode subject = (ObjectNode) e.get("subject");
        subject.put("instanceId", instance);
        subject.put("serviceName", instance.replaceAll("-\\d+$", ""));
        e.put("openedAt", openedAt.truncatedTo(ChronoUnit.MILLIS).toString());
        if (closedAt == null) {
            e.putNull("closedAt");
        } else {
            e.put("closedAt", closedAt.truncatedTo(ChronoUnit.MILLIS).toString());
        }
        e.put("eventTime", eventTime.truncatedTo(ChronoUnit.MILLIS).toString());
        e.put("detectedAt", Instant.now().truncatedTo(ChronoUnit.MILLIS).toString());
        e.put("peakProbability", peak);
        e.put("triggerEventId", UUID.randomUUID().toString());
        assertThat(Contracts.errors("anomaly-episode.1.0.json", e)).isEmpty();
        return e;
    }

    static void send(ObjectNode episode) throws Exception {
        producer.send(new ProducerRecord<>(
                        EPISODES,
                        episode.at("/subject/instanceId").asText(),
                        episode.toString().getBytes(StandardCharsets.UTF_8)))
                .get();
    }

    JsonNode awaitAlert(UUID episode, Duration timeout) throws Exception {
        Instant end = Instant.now().plus(timeout);
        while (Instant.now().isBefore(end)) {
            JsonNode page = json(http.getForObject("/api/v1/alerts?limit=200", String.class));
            for (JsonNode a : page.get("items")) {
                if (a.get("episodeId").asText().equals(episode.toString())) {
                    return a;
                }
            }
            Thread.sleep(100);
        }
        throw new AssertionError("no alert for episode " + episode + " within " + timeout);
    }

    String stateOf(UUID episode) {
        return scalar("select state from alert where episode_id = '" + episode + "'");
    }

    ResponseEntity<String> post(String path, String body, String actor) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.set("X-Actor", actor);
        return http.exchange(path, HttpMethod.POST, new HttpEntity<>(body, h), String.class);
    }

    static JsonNode json(String text) {
        try {
            return Contracts.MAPPER.readTree(text);
        } catch (IOException e) {
            throw new IllegalStateException(text, e);
        }
    }

    static String header(ConsumerRecord<String, String> r, String name) {
        var h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    static ConsumerRecord<String, String> awaitRecord(String topic, Predicate<ConsumerRecord<String, String>> match) {
        return awaitRecords(topic, match, 1).get(0);
    }

    static List<ConsumerRecord<String, String>> awaitRecords(
            String topic, Predicate<ConsumerRecord<String, String>> match, int count) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            List<TopicPartition> parts = consumer.partitionsFor(topic).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            consumer.assign(parts);
            consumer.seekToBeginning(parts);
            List<ConsumerRecord<String, String>> found = new ArrayList<>();
            Instant end = Instant.now().plusSeconds(15);
            while (Instant.now().isBefore(end) && found.size() < count) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(200))) {
                    if (match.test(r)) {
                        found.add(r);
                    }
                }
            }
            assertThat(found).as("records in " + topic).hasSize(count);
            return found;
        }
    }

    static void await(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        Instant end = Instant.now().plus(timeout);
        while (!condition.getAsBoolean()) {
            if (Instant.now().isAfter(end)) {
                throw new AssertionError("condition not met within " + timeout);
            }
            Thread.sleep(100);
        }
    }

    static void readLines(InputStream in, BlockingQueue<String> out) {
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                out.add(line);
            }
        } catch (IOException ignored) {
            // closed by the test
        }
    }

    /** The lines of the next SSE event (comments skipped), up to its blank line. */
    static List<String> nextEvent(BlockingQueue<String> lines, Duration timeout) throws InterruptedException {
        List<String> event = new ArrayList<>();
        Instant end = Instant.now().plus(timeout);
        while (Instant.now().isBefore(end)) {
            String line = lines.poll(100, TimeUnit.MILLISECONDS);
            if (line == null || line.startsWith(":")) {
                continue;
            }
            if (line.isEmpty()) {
                if (!event.isEmpty()) {
                    return event;
                }
                continue;
            }
            event.add(line);
        }
        throw new AssertionError("no SSE event within " + timeout + ", partial: " + event);
    }

    static String dbUrl() {
        return "jdbc:postgresql://" + DB.getHost() + ":" + DB.getMappedPort(5432) + "/alerting_db";
    }

    static String scalar(String sql) {
        try (Connection c = DriverManager.getConnection(dbUrl(), "postgres", SUPER_PASSWORD);
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        } catch (SQLException e) {
            throw new IllegalStateException(sql, e);
        }
    }

    static void superuserUpdate(String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(dbUrl(), "postgres", SUPER_PASSWORD);
                Statement st = c.createStatement()) {
            st.executeUpdate(sql);
        }
    }
}
