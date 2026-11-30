# Fleet simulator

Creates fake but realistic telemetry for a fleet of 35 services x 10 instances (350 instances) that report
every 15 seconds. This is the only data source of the project (spec A-04): real agents are out of scope.

**Version 1 (week 6)** adds to the normal traffic the events of spec 9.1, with the ground truth of spec 9.2:
seven kinds of faults (S1-S7), harmless look-alikes (B1-B3) and delivery noise (B5). Design: ADR-0014.

## How the data is made (in simple words)

1. Each service gets a random "personality": how busy it is, how much CPU one request costs, how much memory it has.
2. Requests per second follow the clock: busy in the afternoon, quiet at night, lower at weekends, plus noise (B4).
3. CPU, threads, latency and network are **calculated from the traffic**, so they move together like in a real system.
4. Memory slowly climbs and drops in a saw-tooth, like garbage collection.
5. **Harmless events** (labelled normal): traffic spikes of 2-5x where latency does not move (B1), rolling restarts
   (B2), nightly batch jobs with disk and CPU bursts (B3).
6. **Incidents** (about 180 a day over the fleet): one instance slowly degrades (S1 memory leak, S2 CPU runaway, S3
   thread-pool exhaustion, S4 disk contention, S5 network saturation, S6 slow downstream service), or a slow service
   drags the services that call it down with it (S7). Each incident ramps for 5-30 minutes, then **breaks the SLO
   exactly at its recorded failure time** (p95 latency above 1,000 ms or errors above 5 %; S1: out of memory), stays
   broken a few minutes and recovers. About 15 % recover on their own before they break.
7. **Delivery noise** (B5): 2 % of samples are lost, 0.25 % arrive late, 0.25 % arrive twice, timestamps jitter.

Everything is derived from a **seed**. The same seed gives the same data, always. Each service and day is
generated independently, so any one day can be re-created alone (incidents that cross midnight included).
`configs/default.yaml` is the configuration of dataset D1; setting the rates to 0 gives the plain normal fleet.

## Commands

```bash
pip install -e ".[dev]"                        # once

python -m fleet_sim describe                   # fleet size and expected volume

# offline: write data files
python -m fleet_sim generate --out data/d1-sample --start 2026-11-01 --days 1 --format parquet
python -m fleet_sim generate --out data/quick --services 2 --days 1 --format csv      # small and fast

# live: act like the monitoring agents and POST to the gateway
python -m fleet_sim live --url http://localhost:8081/api/v1/telemetry/ingest            # real time, until Ctrl-C
python -m fleet_sim live --speed 60 --duration 30 --incidents-out run-incidents.jsonl  # + ground truth of the run
```

Dataset **D1** (spec 9.1: 10 days, seed 42; 20,160,000 samples taken, about 19.76 million rows after B5's 2 % drop):

```bash
python -m fleet_sim generate --out data/d1 --start <a recent date> --days 10 --format parquet --name D1
```

Use a start date within the last 80 days if D1 will be loaded into TimescaleDB: the 90-day retention policy deletes
older rows, and the bulk loader refuses such a dataset (ADR-0015).

## Output

```
data/d1/
  manifest.json                      seed, config, row counts, label totals, SHA-256 hashes
  incidents.jsonl                    ground truth: one incident per line (contract ground-truth-incident.1.0.json)
  date=2026-11-01/part-0000.parquet  one file per UTC day, sorted by time
```

Columns: `event_time, event_id, instance_id, service_name, environment, region, interval_seconds`, the 12 metrics
(`cpu_usage_pct, mem_used_bytes, mem_limit_bytes, net_rx_bps, net_tx_bps, disk_read_bps, disk_write_bps,
active_threads, http_rps, http_error_pct, http_p95_ms, gc_pause_ms_min`), then the ground truth: `label` (1 =
anomalous, spec 9.2), `label_excluded` (grace zone or recovery buffer), `scenario`, `incident_id`, `delay_ms`,
`duplicate`. Exact meaning: `libs/telemetry-contracts/README.md`. Metric names match the `telemetry_event` table
of spec 8.4, so `bench/scripts/bulk_load.py` loads them with `COPY`.

**Reproducibility check.** `manifest.json` has `datasetContentSha256`, a fingerprint of the data values
(independent of CSV vs Parquet), and the SHA-256 of `incidents.jsonl`. Run `generate` twice with the same seed:
the values must be identical.

## Live mode

- One agent per service, named `agent-<service>`. Every 15 s it sends one batch with its 10 instances, plus any late
  samples that arrive now and a second copy of the previous interval's duplicated samples (B5). The summary line
  counts them (`late=`, `duplicates=`); the database keeps one copy, so rows = accepted - duplicates.
- API key is `dev-agent-<service>` (development rule from `configs/default.yaml`; the gateway's dev seed has the same keys).
- `429`, `503` and network errors are retried with jittered exponential backoff and `Retry-After` is respected.
  Other errors (400, 401, 403, 413, 415, 422) are counted and **not** retried, because the data can never become valid.
- **Speed above 1.** The gateway rejects timestamps older than 24 h or more than 5 minutes in the future. So a
  fast run starts in the past and ends at "now": `--speed 60 --duration 30` sends 30 minutes of data that ends at the current time.
  `--duration` is therefore required when `--speed` is above 1, and `speed x duration` must stay below 23 hours.

## Tests

```bash
python -m pytest -q
```

113 tests (1 expected skip: the "pyarrow missing" message): configuration, determinism, daily volume, realism, the
contracts (ingest and ground truth), offline datasets and manifest, live mode against a fake gateway, and for v1:
the incident schedule over D1's 10 days (contract, 1.49 % positives, 15 % self-healing, no overlap, cascades), the
labels at their exact boundaries, the breach timing and signature of every scenario, the confounders and B5.

## Not implemented yet

| Missing | Spec | Planned |
|---------|------|---------|
| Datasets D1-X, D2 (public), D3 (shifted), D4 (payload corpus) | 9.1 | weeks 7-8 and later |
| Parallel generation for faster D1 / D1-X | 9.1 | when needed |
