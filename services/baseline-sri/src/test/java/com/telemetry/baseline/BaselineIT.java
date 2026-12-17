package com.telemetry.baseline;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import com.telemetry.validation.ContractFiles;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Baseline B0 against a real TimescaleDB prepared by the real init script (baseline_db, role baseline) and a fake
 * detection service (POST /v1/predict) that can be told to fail.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class BaselineIT {

    static final String SUPER_PASSWORD = "test_super";
    static final String KEY = "dev-agent-checkout-api"; // public dev key of the simulator (dev seed)
    static final ObjectMapper MAPPER = new ObjectMapper();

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
                    "ALERTING_DB_PASSWORD", "alerting_test",
                    "BASELINE_DB_USER", "baseline",
                    "BASELINE_DB_PASSWORD", "baseline_test"))
            .withCopyFileToContainer(
                    MountableFile.forClasspathResource("init-db/01-create-databases.sh", 0755),
                    "/docker-entrypoint-initdb.d/01-create-databases.sh");

    static final AtomicBoolean DETECTION_FAILS = new AtomicBoolean(false);
    static final AtomicBoolean DETECTION_DROPS_ONE = new AtomicBoolean(false);
    static final AtomicInteger PREDICT_CALLS = new AtomicInteger();
    static final HttpServer DETECTION = fakeDetection();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", BaselineIT::baselineDbUrl);
        registry.add("spring.datasource.username", () -> "baseline");
        registry.add("spring.datasource.password", () -> "baseline_test");
        registry.add(
                "baseline.detection-url",
                () -> "http://127.0.0.1:" + DETECTION.getAddress().getPort());
    }

    @AfterAll
    static void stopDetection() {
        DETECTION.stop(0);
    }

    @Autowired
    TestRestTemplate http;

    @Autowired
    Environment environment;

    @BeforeEach
    void detectionWorks() {
        DETECTION_FAILS.set(false);
        DETECTION_DROPS_ONE.set(false);
    }

    @Test
    void aValidBatchIsScoredAndStoredBeforeThe200() throws Exception {
        ObjectNode batch = batch();
        String eventId = batch.get("events").get(0).get("eventId").asText();
        int callsBefore = PREDICT_CALLS.get();

        ResponseEntity<JsonNode> answer = post(batch, KEY);

        assertThat(answer.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(answer.getBody().get("accepted").asInt()).isEqualTo(1);
        assertThat(answer.getBody().get("rejected").asInt()).isZero();
        assertThat(PREDICT_CALLS.get()).isEqualTo(callsBefore + 1);
        // synchronous: the row exists the moment the answer arrives
        assertThat(single("SELECT model_version || '|' || anomaly_prob || '|' || (received_at <= scored_at) "
                        + "FROM telemetry_event WHERE event_id = '" + eventId + "'"))
                .isEqualTo("fake-1|0.25|true");
    }

    @Test
    void invalidEventsAreRejectedLikeTheGatewayDoes() throws Exception {
        ObjectNode batch = batch();
        ObjectNode bad = batch.get("events").get(0).deepCopy();
        bad.put("eventId", UUID.randomUUID().toString());
        ((ObjectNode) bad.get("metrics")).put("cpuUsagePercent", 150);
        ((ArrayNode) batch.get("events")).add(bad);

        JsonNode body = post(batch, KEY).getBody();

        assertThat(body.get("accepted").asInt()).isEqualTo(1);
        assertThat(body.get("rejected").asInt()).isEqualTo(1);
        assertThat(body.at("/rejections/0/code").asText()).isEqualTo("SCHEMA_VIOLATION");
        assertThat(body.at("/rejections/0/index").asInt()).isEqualTo(1);
    }

    @Test
    void sendingTheSameBatchTwiceStoresItOnce() throws Exception {
        ObjectNode batch = batch();
        String eventId = batch.get("events").get(0).get("eventId").asText();
        assertThat(post(batch, KEY).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(post(batch, KEY).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(single("SELECT count(*) FROM telemetry_event WHERE event_id = '" + eventId + "'"))
                .isEqualTo("1");
    }

    @Test
    void keysAreCheckedLikeTheGateway() throws Exception {
        ObjectNode batch = batch();
        assertThat(post(batch, null).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(post(batch, "not-a-key").getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        // the key of another agent: 403 (spec 8.1)
        assertThat(post(batch, "dev-agent-cart-api").getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        try (Connection c = superuser();
                Statement st = c.createStatement()) {
            st.execute("UPDATE agent SET status = 'REVOKED' WHERE agent_id = 'agent-sms-worker'");
        }
        ObjectNode other = batch();
        ((ObjectNode) other.get("agent")).put("agentId", "agent-sms-worker");
        assertThat(post(other, "dev-agent-sms-worker").getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    void aFailingDetectionServiceGives503AndNothingIsStored() throws Exception {
        DETECTION_FAILS.set(true);
        ObjectNode batch = batch();
        String eventId = batch.get("events").get(0).get("eventId").asText();
        ResponseEntity<JsonNode> answer = post(batch, KEY);
        assertThat(answer.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(answer.getHeaders().getContentType().toString()).startsWith("application/problem+json");
        assertThat(single("SELECT count(*) FROM telemetry_event WHERE event_id = '" + eventId + "'"))
                .isEqualTo("0");
    }

    @Test
    void brokenAndOversizedBodiesAreRefused() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-API-Key", KEY);
        assertThat(http.postForEntity(url(), new HttpEntity<>("{broken", headers), JsonNode.class)
                        .getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
        String huge = "{\"pad\":\"" + "x".repeat(300 * 1024) + "\"}";
        assertThat(http.postForEntity(url(), new HttpEntity<>(huge, headers), JsonNode.class)
                        .getStatusCode())
                .isEqualTo(HttpStatus.PAYLOAD_TOO_LARGE);
    }

    @Test
    void anAnswerWithoutOnePredictionPerEventIsAFailure() throws Exception {
        DETECTION_DROPS_ONE.set(true);
        assertThat(post(batch(), KEY).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    void envelopeAndSizeRulesOfSpec81() {
        ObjectNode noBatchId = batch();
        noBatchId.remove("batchId");
        ResponseEntity<JsonNode> invalid = post(noBatchId, KEY);
        assertThat(invalid.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(invalid.getBody().get("errors")).isNotEmpty();

        ObjectNode tooMany = batch();
        ArrayNode events = (ArrayNode) tooMany.get("events");
        for (int i = 0; i < 100; i++) {
            events.add(events.get(0).deepCopy());
        }
        assertThat(post(tooMany, KEY).getStatusCode()).isEqualTo(HttpStatus.PAYLOAD_TOO_LARGE);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-API-Key", KEY);
        assertThat(http.postForEntity(url(), new HttpEntity<>("", headers), JsonNode.class)
                        .getStatusCode())
                .isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void aBatchWithOnlyRejectedEventsNeedsNoScoring() {
        ObjectNode batch = batch();
        ((ObjectNode) batch.get("events").get(0).get("metrics")).put("cpuUsagePercent", 150);
        int callsBefore = PREDICT_CALLS.get();
        ResponseEntity<JsonNode> answer = post(batch, KEY);
        assertThat(answer.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(answer.getBody().get("accepted").asInt()).isZero();
        assertThat(PREDICT_CALLS.get()).isEqualTo(callsBefore);
    }
    /** Spec 13.3: Tomcat with 200 platform threads; the agent seed and the hypertable are in place. */
    @Test
    void theReferenceSetupOfSpec133() throws Exception {
        assertThat(environment.getProperty("server.tomcat.threads.max")).isEqualTo("200");
        assertThat(environment.getProperty("spring.threads.virtual.enabled")).isEqualTo("false");
        assertThat(single("SELECT count(*) FROM agent WHERE agent_id LIKE 'agent-%'"))
                .isEqualTo("35");
        assertThat(single("SELECT count(*) FROM timescaledb_information.hypertables "
                        + "WHERE hypertable_name = 'telemetry_event'"))
                .isEqualTo("1");
        assertThat(http.getForObject("/health/ready", JsonNode.class)
                        .get("status")
                        .asText())
                .isEqualTo("UP");
    }

    // ------------------------------------------------------------------ helpers

    /** The contract's valid example with fresh timestamps and a new eventId per call (tests stay independent). */
    private static ObjectNode batch() {
        ObjectNode batch = ContractFiles.freshValidBatch(Instant.now());
        ((ObjectNode) batch.get("events").get(0))
                .put("eventId", UUID.randomUUID().toString());
        return batch;
    }

    private ResponseEntity<JsonNode> post(ObjectNode batch, String key) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (key != null) {
            headers.set("X-API-Key", key);
        }
        return http.postForEntity(url(), new HttpEntity<>(batch.toString(), headers), JsonNode.class);
    }

    private static String url() {
        return "/api/v1/telemetry/ingest";
    }

    private static HttpServer fakeDetection() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/v1/predict", exchange -> {
                PREDICT_CALLS.incrementAndGet();
                JsonNode request = MAPPER.readTree(exchange.getRequestBody());
                byte[] out;
                int status;
                boolean chunked =
                        "chunked".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Transfer-Encoding"));
                if (chunked) { // B0 must send a sized body (a chunked one broke the real detection server, week 7)
                    status = 411;
                    out = "{\"status\":411,\"title\":\"Length Required\"}".getBytes(StandardCharsets.UTF_8);
                } else if (DETECTION_FAILS.get()) {
                    status = 500;
                    out = "{\"status\":500,\"title\":\"boom\"}".getBytes(StandardCharsets.UTF_8);
                } else {
                    ObjectNode answer = MAPPER.createObjectNode();
                    answer.put("scoredAt", Instant.now().toString());
                    ArrayNode predictions = answer.putArray("predictions");
                    int skip = DETECTION_DROPS_ONE.get() ? 1 : 0;
                    for (JsonNode e : request.get("events")) {
                        if (skip-- > 0) {
                            continue;
                        }
                        ObjectNode p = predictions.addObject();
                        p.put("eventId", e.get("eventId").asText());
                        p.putObject("prediction")
                                .put("probability", 0.25)
                                .put("isAnomaly", false)
                                .put("threshold", 0.5)
                                .put("modelVersion", "fake-1")
                                .put("featureSetVersion", "none")
                                .put("warmup", false);
                    }
                    status = 200;
                    out = MAPPER.writeValueAsBytes(answer);
                }
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, out.length);
                exchange.getResponseBody().write(out);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String baselineDbUrl() {
        return "jdbc:postgresql://" + DB.getHost() + ":" + DB.getMappedPort(5432) + "/baseline_db";
    }

    private static Connection superuser() throws SQLException {
        return DriverManager.getConnection(baselineDbUrl(), "postgres", SUPER_PASSWORD);
    }

    private static String single(String sql) throws SQLException {
        try (Connection c = superuser();
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }
}
