# analytics-service

Stores every scored event in TimescaleDB and lets you read it back over HTTP.

Java 21, Spring Boot 3.5 MVC on virtual threads, Spring Kafka, JdbcTemplate batch writes, Flyway (spec 6.5).
Port **8082** (8080 = Pi-hole on the dev machine, 8081 = gateway).

## What it does today (Stage 2, step 3)

**Writer (FR-ANA-01).** Consumer group `analytics-writer` reads `telemetry.scored.v1` in batches of up to 500
records (or whatever arrived within ~200 ms) and, for each batch:

1. parses each record against `telemetry-scored-event.1.0.json`; broken ones are copied to `telemetry.scored.v1.dlq`
   with the reason in headers (and Kafka must confirm that copy);
2. inserts the good ones into `telemetry_event` in **one transaction**, `ON CONFLICT DO NOTHING`, so a repeated event
   (same instance, time and eventId) is skipped instead of stored twice;
3. only then are the Kafka offsets committed.

If the database fails, the batch is retried every 2 s and nothing is committed: lag grows, nothing is lost, and the
rows arrive once the database is back (spec 6.8). A stats line is logged every 10 s:
`consumed=... inserted=... duplicates=... dead_lettered=...`.

**Schema.** Flyway migration `V1__telemetry_event.sql` creates `telemetry_event` exactly as spec 8.4: hypertable on
`event_time` with 1-day chunks, primary key `(instance_id, event_time, event_id)`, the two indexes. Compression,
retention and continuous aggregates come in week 6 as `V2`, `V3`, ... (never edit `V1` once applied).

**Query API v1 (week 14; spec 8.2, contract `libs/telemetry-contracts/openapi/analytics-api.yaml` 1.0.0):**

| Endpoint | What it answers | Workload query (spec 13.2) |
|----------|-----------------|----------------------------|
| `GET /api/v1/analytics/summary?window=5m` | events/min, anomaly rate, services, instances, active model | |
| `GET /api/v1/analytics/services` | latest health per service over the last 5 min (OK, DEGRADED, ANOMALOUS, STALE) | Q1 |
| `GET /api/v1/analytics/services/{service}/series?metric=&from=&to=&granularity=auto&maxPoints=` | service series from the continuous aggregates | Q2, Q3, Q7 |
| `GET /api/v1/analytics/instances/{instanceId}/series?metric=&from=&to=` | instance series with anomaly scores; raw, or 1-min aggregates for long windows | Q4 |
| `GET /api/v1/analytics/anomalies?from=&to=&service=&cursor=` (or `&bucket=1h`) | anomaly feed, newest first (or counts per bucket) | Q5 |
| `GET /api/v1/analytics/top?metric=httpLatencyP95Ms&n=10&window=24h` | top-N instances by maximum | Q6 |

- **Automatic granularity:** the finest source whose number of points fits `maxPoints` (at most 2,000): raw 15-s
  samples (instance series only), then 1 min, 5 min, 1 h. The response says which one it used.
- Windows at most 31 days; lists use opaque cursors (`nextCursor`); errors are RFC 9457 problem details (400 bad
  input, 503 database down).
- **Cache and ETag (FR-ANA-06):** answers are cached 5 s (window ending in the last minute) or 30 s; every response
  has a strong `ETag`, and `If-None-Match` gets `304`.
- **Two query modes** on the same API (spec 13.3): `ANALYTICS_QUERY_MODE=optimised` (default) or `naive` = baseline
  **B1** (on-the-fly `time_bucket` over the raw table, no cache). B1 runs against its own database
  `analytics_b1_db`, built by `db/b1` (plain table, primary key only). On a volume created before week 14, create it
  once by hand:
  ```powershell
  docker exec telemetry-timescaledb psql -U postgres -c "CREATE DATABASE analytics_b1_db OWNER analytics" -c "REVOKE ALL ON DATABASE analytics_b1_db FROM PUBLIC"
  docker exec telemetry-timescaledb psql -U postgres -d analytics_b1_db -c "CREATE EXTENSION IF NOT EXISTS timescaledb"
  ```
- `ANALYTICS_CLOCK_FIXED=2026-12-16T12:00:00Z` pins "now" for benchmark runs on the (historical) dataset D1.

Probes: `/health/live`, `/health/ready` (ready includes the database). Metrics at `/metrics`, including
`analytics_query_seconds{query,mode}` per named query.

**Not yet:** JWT security (Keycloak, week 15), the SSE live channel `/stream/live` (week 16).

## Build, test, run (PowerShell)

```powershell
cd services\analytics-service
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-21.0.12.101-hotspot"

mvn test                       # 12 tests, about 1 minute; Docker must be running
mvn package -DskipTests
# needs Kafka + TimescaleDB from infra/compose running
& "$env:JAVA_HOME\bin\java" -jar target\analytics-service-0.1.0.jar
```

Settings via environment variables: `KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_HOST`, `POSTGRES_PORT`,
`ANALYTICS_DB_USER`, `ANALYTICS_DB_PASSWORD` (defaults: the local dev values of `.env.example`).

## Tests

| Test class | What it proves |
|-----------|----------------|
| `ScoredEventParserTest` | every column is mapped from the contract example; broken records and values too large for the columns are poison |
| `AnalyticsIntegrationTest` | real Kafka + real TimescaleDB, the database prepared by **the real `infra/compose/init-db` script**: the table is exactly spec 8.4 (hypertable, 1-day chunks, primary key order, indexes, owner `analytics`); 50 events + 10 replayed copies give exactly 50 rows with the right values; poison goes to the DLQ; offsets are committed; during a database outage nothing is committed and the rows arrive afterwards; the query endpoint (order, exclusive `to`, 2,000-point limit, 400 problem details); probes |
