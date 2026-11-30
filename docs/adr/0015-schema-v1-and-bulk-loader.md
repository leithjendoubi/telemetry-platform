# ADR-0015: schema v1 (compression, retention, continuous aggregates) and the bulk loader

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-11-30
- Context: week 6, FR-ANA-01, FR-ANA-02, FR-ANA-05, spec 8.4.

## Decisions

1. **Schema v1 = two new Flyway migrations**, V1 untouched. `V2__compression_and_retention.sql`: the spec's classic
   compress options (segment by `instance_id`, order by `event_time DESC`), compression after 7 days, raw retention
   90 days. `V3__continuous_aggregates.sql`: `cagg_service_1m` exactly as spec 8.4, `cagg_service_5m` on it,
   `cagg_service_1h` on that (hierarchical), `cagg_instance_1m`; sums, counts and maxima only; real-time aggregation
   on; aggregate retention 180 days (1 min) and 2 years (1 h) as spec 8.4, **1 year for 5 min** (not in the spec).
2. **Tests** (`AnalyticsIT`, Testcontainers, the compose image): the policies exist with the spec's values; 480 rows
   roll up to identical totals in all four views; real-time aggregation shows rows before any refresh; an average from
   the aggregate (`sum / samples`) equals the raw average; a replay into a **compressed** chunk is still skipped by
   `ON CONFLICT DO NOTHING` (the writer stays idempotent after compression). Planted bug caught (`max(samples)` in the
   1-hour view). TimescaleDB warns that `event_id` (part of the primary key) is neither a segment-by nor an order-by
   column; the spec's settings are kept, the replay test passes, and week 14 measures whether it matters.
3. **FR-ANA-01 writer** was built in week 4. Week 6 adds a test that pins its batch settings (500 records, 200 ms,
   batch listener, batch acks, no auto-commit); replay and commit-after-database tests already existed.
4. **Bulk loader in Python** (`bench/scripts/bulk_load.py`, psycopg 3): COPY into a temporary staging table, then
   `INSERT ... ON CONFLICT DO NOTHING`, one transaction per day file. Reloading inserts nothing (tested). The
   manifest's SHA-256 values are checked first. Unscored rows get `model_version = 'bulk-unscored'`,
   `received_at = scored_at = event_time`. Python because the datasets are Parquet and the simulator already ships
   pyarrow; a Java loader would need the Hadoop Parquet stack. It connects as the analytics role (database per service).
5. **Backfill refreshes the aggregates.** Found while testing: the refresh policies only look back 2 h / 1 day /
   3 days, so loaded history never reached the aggregates (the 1-hour view was empty). The loader refreshes the loaded
   range, parents first. The smoke test checks the 1-hour aggregate equals the loaded rows (planted bug caught).
6. **Retention guard.** The 90-day policy would delete an old dataset (D1 generated with its default start 2026-01-01
   would vanish at the next policy run). The loader refuses datasets older than the policy and says which `--start`
   to use. D1 for the benchmarks (week 7) is therefore generated with a recent start date, recorded in its manifest.
7. **Throughput**: about 17,000-25,000 rows/s on the development machine (spec BM-11: at least 5,000 rows/s, stretch
   20,000). Measured properly in week 7.

## Consequences

- `smoke_test.py` gained step 11 (bulk load twice + aggregate check); `bench/requirements.txt` adds psycopg.
- The IT test that needed 2,100 rows used 2026-01-01; it now uses recent days because the retention job may run.
