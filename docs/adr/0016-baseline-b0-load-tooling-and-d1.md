# ADR-0016: baseline B0, load-test tooling and dataset D1 (week 7)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-17
- Context: week 7 of spec 16.2 (B0 frozen; first exploratory measurements; D1 with manifest). Spec 13.1, 13.3,
  4.2, 9.1, BM-03, BM-06, BM-11, BM-12.

## Decisions

1. **Shared validation module** (`libs/telemetry-validation`, X1): the gateway's validator moved unchanged into a
   Maven module, so B0 validates with exactly the same code (spec 13.3).
2. **Detection `POST /v1/predict`** (X2, contract `openapi/detection-api.yaml`): the consumer and the endpoint call
   one `predict()` function (FR-DET-05).
3. **B0** (`services/baseline-sri`, X3): Spring Boot MVC on Tomcat with 200 platform threads, virtual threads off;
   per request API key, shared validation, synchronous `POST /v1/predict`, synchronous JDBC insert, `200`. Compose
   profile `bench`, port 8085, the resource envelope of spec 6.7 in `docker-compose.bench.yml` for both systems.
   **Frozen** after this commit (tag `b0-frozen`): later changes to B0 need a new ADR, because every comparison of
   E-01 is against this code.
4. **Two connection bugs found by the first B0 trial** (1.5 % `503` at 50 requests/s): the JDK HTTP client tried an
   `h2c` upgrade and sent the predict body chunked, while the detection server spoke HTTP/1.0 and closed every
   connection, so a reused connection failed with "no bytes". Fixes on both sides: B0 forces HTTP/1.1 and sends a
   sized body; detection answers HTTP/1.1 with keep-alive and also reads chunked bodies. Tests: B0's fake detection
   answers `411` to a chunked body; detection tests send a chunked body and reuse one connection for 4 requests.
   After the fix: 0 % `5xx`.
5. **Load tooling** (X4), JMeter in Docker (`alpine/jmeter:5.6.3`, nothing installed on Windows):
   - `bench/jmeter/ingest-open-model.jmx`: open model, Precise Throughput Timer, raw CSV samples (spec 13.1 method 1).
   - `bench/scripts/make_corpus.py`: D4-style corpus from the simulator (unique eventIds, timestamps inside the
     gateway's 24-h window, one event per request for L1/L2, `--events-per-request 50` for L2b).
   - `bench/scripts/latency_report.py`: percentiles with NumPy from the raw samples after the warm-up; BM-03 counts
     only `5xx` (intentional `4xx` and `429` excluded).
   - `bench/scripts/run_load.py`: one run = corpus, JMeter, report, **event accounting** (BM-06: sent = samples;
     accepted = records on `telemetry.raw.v1` = rows stored in the sent time window within 60 s; no duplicate rows),
     `summary.json` with the environment disclosure of spec 13.1 (committed), raw files in `raw/` (not in Git).
   - The accounting window uses the earliest and latest event of the sent requests, not the first and last line:
     the simulator's sensor jitter (B5) puts some events of an interval before the first one (found in a trial:
     157 events looked missing).
   - Unit tests `bench/tests/` (latency report, corpus, accounting window); planted bug (429 counted as a server
     error) caught.
6. **D1** (X5): `fleet_sim generate --start 2026-12-07 --days 10` (a recent start keeps it inside the 90-day
   retention). 19,756,092 rows, 1,652 incidents, **1.20 % positive events** (spec: about 1.5 %, range 1.0-2.0 %; the
   schedule for these ten days implies 1.21 %, the days from 2026-01-01 1.49 %; kept as generated). Manifest in
   `bench/datasets/d1/`, data files not in Git. Generated twice: identical hashes (D-06). The generator label said
   `v0-normal-only` although faults exist since week 6: fixed to `v1-faults-confounders`, simulator version 1.0.0.
7. **Partial load on the development machine.** The machine had about 28 GB free disk, so only the first 3 days of
   D1 were loaded (5,926,403 rows, 14,200 rows/s including the aggregate refresh; BM-11 bulk target 5,000 rows/s).
   `bulk_load.py --days N` was added for that. Day chunks older than 7 days compress **5.7 : 1** (788 MB to 138 MB;
   BM-12 target 5 : 1). The full 19.76M-row load is part of the benchmark campaign on the reference host.

## Rehearsal numbers (development machine, not the reference host of spec 13.1)

Short trials at 50 requests/s, 40 s with 10 s warm-up, one event per request, full stack on Docker Desktop:
platform p50 10 ms / p95 24 ms / p99 32 ms; B0 p50 9 ms / p95 36 ms / p99 49 ms; 0 % `5xx`; accounting exact for
both (2,017 and 2,020 events). These check the method, not the targets: the warm-up is 10 s instead of 300 s, there
is one repetition instead of five, the load generator shares the host, and Windows plus Docker Desktop is not the
Linux reference host. `summary.json` files record `"reference_host": false`.

## Consequences

- The method of spec 13.1 is implemented end to end; the campaign of weeks 20-21 reruns it with the real profiles.
- The spec's reference host (16 vCPU, 32 GiB, Linux, separate load generator) is still not available: every
  number measured on this machine stays labelled as a rehearsal.
