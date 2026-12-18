# ADR-0022: query API v1, baseline B1 and the query workload (week 14)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-18
- Context: week 14 of spec 16.2 (analytics optimisation: chunking, indexes, compression, continuous aggregates,
  retention; query API with automatic granularity; B1 and the 7-query workload with EXPLAIN evidence; key outputs
  "Query API v1" and "B1 versus optimised numbers"). Spec 8.2, 13.2 (Q1-Q7, BM-12..14), 13.3 (B1), FR-ANA-03, 06,
  07. The schema optimisations themselves (hypertable, compression, retention, aggregates) exist since week 6
  (ADR-0015); this week adds the read side that uses them and the baseline that measures them.

## Decisions

1. **Contract first**: `analytics-api.yaml` 1.0.0 with the six analytics endpoints of spec 8.2 (`/summary`,
   `/services`, `/services/{service}/series`, `/instances/{instanceId}/series`, `/anomalies`, `/top`). The 0.1.0
   instance series keeps its fields (new ones are optional). `/stream/live` (FR-ANA-04) is built with the
   dashboard's SSE in week 16; JWT (role VIEWER) with Keycloak in week 15.
2. **Automatic granularity** (FR-ANA-03): the finest source whose point count in the window fits `maxPoints`
   (default and hard limit 2,000): raw 15-s samples (instance series only), then `cagg_*_1m`, `_5m`, `_1h`. An
   explicit granularity that needs more points is a 400. Bucket rule, the same in both modes: a bucket that starts
   before `from` is included whole, and so is the last bucket that starts before `to`.
3. **Q1-Q7 mapping** (written into the contract): Q1 `/services`; Q2 service series 1 h (1 min); Q3 24 h with
   `maxPoints=300` (5 min; at the default limit 24 h would fit 1-min buckets); Q4 instance series 6 h raw; Q5
   `/anomalies?bucket=1h` over 7 days; Q6 `/top` 24 h; Q7 service series 30 days (1 h). The maximum window is
   therefore 31 days (was 7).
4. **Two query modes behind one interface** (`Queries`): `OptimisedQueries` reads the continuous aggregates;
   `NaiveQueries` (B1) computes everything with `time_bucket` on `telemetry_event`. Q1, Q4 and the anomaly feed
   have the same SQL text in both; there the difference is only the physical design. Chosen by
   `analytics.query.mode`; an integration test runs both on the same rows and requires equal answers (only the
   float rounding of the aggregates' `real` sums may differ, relative 1e-5).
5. **B1's physical design** (spec 13.3 "primary key only, no secondary indexes, no continuous aggregates, no
   compression, no cache"): its own database `analytics_b1_db` (same owner role: it belongs to the analytics
   service), built by `db/b1`: the spec 8.4 columns and primary key on a **plain table**, not a hypertable, because
   spec 16.2 row 14 lists chunking among the optimisations being measured. Compose service `analytics-b1`
   (profile `bench`, port 8087, same image, Kafka listener off), loaded by `bulk_load.py --target b1` with the same
   rows.
6. **Cache and ETag** (FR-ANA-06): Caffeine in front of the optimised queries, 5 s for a window that ends in the
   last minute and 30 s otherwise; `ShallowEtagHeaderFilter` gives a strong ETag and 304. Both are off in naive mode.
7. **"Now" can be pinned**: `ANALYTICS_CLOCK_FIXED` sets the clock of the windows that end "now" (`/summary`,
   `/services`, `/top`), so the workload can run on D1, which lies in the past. Empty in normal operation.
8. **Workload and evidence tooling**: `bench/jmeter/query-workload.jmx` (closed model, 20 virtual users, labels
   Q1..Q7) driven by `bench/scripts/run_queries.py load`; percentiles per query offline (`latency_report.py`
   gained a label filter); `run_queries.py compare` gives BM-14 (geometric mean of the p95 ratios, no query
   slower); `run_queries.py explain` collects EXPLAIN (ANALYZE, BUFFERS) of the statements the service really
   runs, through `auto_explain` enabled for the analytics role in one database for one restart, then reset. So the
   plans are those of the real statements, not of hand-copied SQL.
9. **Named-query metrics**: `analytics_query_seconds{query, mode}` (spec 12.2), e.g. `q4_instance_raw`,
   `service_series_1h`.

## Consequences

- The dashboard (weeks 15-16) has the endpoints it needs, with a generated client from the contract.
- B1 and optimised are comparable request by request, on the same API and the same rows.
- Measurements on the development machine are a rehearsal (spec 13.1 reference host not available), disclosed in
  every `summary.json`; the formal LQ runs are part of benchmark campaign I (week 20).
