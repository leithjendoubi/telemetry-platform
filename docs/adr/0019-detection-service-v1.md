# ADR-0019: detection service v1 (week 11)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-17
- Context: week 11 of spec 16.2 (detection service: consumer, micro-batching, `/v1/predict`, model loading and
  verification, episode logic; latency profiling; key outputs BM-07 and BM-08 first measurements). Spec 6.5, 7.3,
  8.2, 8.3, 9.8, 4.3, FR-DET-01..06, 09, 10. Replaces the pass-through stub of ADR-0002.

## Decisions

1. **Detection core without Kafka or HTTP** (import-linter contract): `registry` (model loading), `windows` (the
   InstanceHealthWindow store), `scorer` (one micro-batch: windows, feature set v1, one `predict_proba`), `episodes`
   (EpisodePolicy and `anomaly.episode.v1` records). The Kafka loop (`service`) and the HTTP API (`api`, `predict`)
   are adapters around it. The consumer and `POST /v1/predict` call the same `Scorer.score` (FR-DET-05); the
   endpoint has its own window store, so requests never touch the consumer's windows or episodes.
2. **Model loading (FR-DET-06, spec 9.8).** The registry folder is mounted read-only. Before anything is unpickled:
   manifest name/version = folder, semantic version, status servable, feature-set version and the ordered 62 names
   equal to the installed `telemetry-features`, every listed file present, a plain name and with the manifest's
   SHA-256, and scikit-learn / NumPy / SciPy / joblib / telemetry-features installed in the manifest's versions.
   Any mismatch stops the process with exit code 3 and the reason in the log; it never scores with an unverified
   model and is never "ready". `GET /v1/model` returns the verified manifest data.
3. **STAGED models** load only with `DETECTION_ALLOW_STAGED=true` (compose and CI; logged as a warning). rc.1 is
   STAGED until the week-13 gate (spec 9.9: only a VERIFIED model becomes ACTIVE).
4. **Registered artefacts are committed** (`ml/registry/*/*/pipeline.joblib` and `baseline_table.parquet`, 380 KB
   for rc.1), so compose and CI run the real model. They are immutable and checked by hash at every start.
   Supersedes ADR-0018's "binaries git-ignored" for registered versions; unregistered training output stays
   ignored.
5. **One dependency lock for training and serving** (spec 9.8): `services/detection-service/requirements.lock`
   pins the same scikit-learn, NumPy, SciPy, joblib, pyarrow and threadpoolctl as `ml/pipeline/requirements.lock`
   (checked by `tests/test_lock.py`). The image installs the lock with `--no-deps` and runs `pip check`; CI
   installs with the lock as constraints. pip-audit audits the lock file.
6. **HTTP: FastAPI on uvicorn** (spec 6.5), one worker in a daemon thread beside the consume loop. `POST
   /v1/predict` never scores on the event loop: it hands the request body to ONE scoring thread and awaits the
   answer; that thread takes every request waiting at that moment, validates each and scores them with one
   `predict_proba` call (up to 64 events, never waiting for more). Its LAT-INF is measured from the request's
   arrival. Two designs failed BM-08 first: one request at a time under a lock saturated at 108 requests/s (a
   `predict_proba` call costs about 9 ms whatever the row count); 32 request threads validating in parallel held
   the rate but GIL hand-offs gave p99 368 ms. The week-7 regressions (keep-alive, chunked bodies) stay tests.
7. **Window store (spec 7.3).** At most 60 samples per instance, timestamps strictly increasing. A late or
   duplicate sample is scored on a temporary causal window (stored samples older than it, plus itself), not
   stored, counted (`detection_samples_out_of_order_total`) and kept out of the episode policy, so every accepted
   event still gets exactly one scored record (BM-06). A gap of more than 5 minutes starts the window again
   (restart, rebalance, agent outage). Warm-up (FR-DET-09): a sample with fewer than 20 samples before it in its
   window. At most 10,000 instances are kept (least recently seen forgotten).
8. **Micro-batches (FR-DET-02):** at most 64 records, or what arrived within 20 ms of the first; features are cast
   to float32 as in training; one `predict_proba`; produce scored records and episode records, flush, commit.
   One BLAS/OpenMP thread (`threadpool_limits(1)` plus `OMP_NUM_THREADS=1`; ADR-0018 point 6).
   librdkafka's `consume(n, timeout)` returns only once it has n records or the timeout passed, so the loop asks
   for one record, then takes what is already fetched without waiting (`timeout=0`), then waits for one record at
   a time until the 20-ms deadline. Each record's t_cons (spec 4.3) is the moment it was dequeued. Found by the
   first BM-08 rehearsal: asking for 64 at once made every micro-batch full (64 records, about 250 ms of hidden
   waiting at 250 events/s), invisible to LAT-INF because t_cons was taken after the call returned.
9. **Episodes (FR-DET-04).** The shared `EpisodeTracker` (3 of 5 open, none of 8 close) gets in-order predictions
   only; predictions of an incomplete window count as negatives: warm-up, and every sample with fewer than 59
   samples before it (`DETECTION_EPISODE_MIN_HISTORY`). The model was trained on full 60-sample windows; in the
   first smoke test, 18 of 24 episodes opened 21-36 samples after a cold start (3.4 % positive predictions at
   positions 21-40 against 1.7-2.1 % afterwards), so every restart raised false episodes. The scored records keep
   the model's prediction and the spec's 20-sample `warmup` flag unchanged. Records: OPENED, UPDATED (new peak probability), CLOSED; contract
   `anomaly-episode.1.0.json`. `episodeId` = UUIDv5(instanceId, opening eventId), so a replay after a crash yields
   the same id (consumers de-duplicate on episodeId, type and triggerEventId). The explanation is the top 3 of the
   8 key metrics by |z| of the current value against the instance's previous samples in the window (standard
   deviation floored at 1 % of the mean plus 1e-3). `detectedAt` starts the alert-freshness clock (SLO-4, AT-05).
10. **Latency profile (spec 4.3).** Stage histogram per micro-batch: parse, window, features, model (= LAT-MODEL,
    BM-07), publish; per event `detection_inference_latency_seconds` (LAT-INF of the consumer path, BM-08) and
    `detection_predict_duration_seconds` (LAT-INF of `/v1/predict`). The CONSUMER span of a record starts when it
    was consumed, so its duration in Tempo is its LAT-INF too. BM-07 runs as `python -m detection_service.benchmark`
    inside the image with `--cpus 2`; BM-08 with `bench/scripts/bm08.py`.

## Verification

- 83 pytest tests (94 % coverage), incl. exact parity of the live path with the training featurisation on the real
  rc.1 model (atol 1e-12), the golden feature rows through the service's window store, model refusal cases, an
  episode opened and closed through Kafka, the 20-ms batch window against a librdkafka-like consumer, and
  concurrent `/v1/predict` requests batched yet each answered as if alone. Planted bugs caught: hash check
  skipped; duplicates stored; late window not causal; warm-up counted as positive; partial windows opening
  episodes; no float32 cast; micro-batches above 64; asking librdkafka for 64 records at once; one
  `predict_proba` per request; episodes published to the wrong topic.
- Smoke test `--clean --obs` 77/77 (24 episodes before the full-window rule, 3 after, on the same traffic).
- BM-07 in the image with `--cpus 2`: LAT-MODEL p99 8.2 ms (target 20, stretch 10).
- BM-08 at 250 requests/s, 6-min runs with 1-min warm-up (a rehearsal on the development machine with the whole
  stack, Grafana and JMeter on it; spec 13.1 asks for 65 min on the reference host): consumer path p95 70 ms,
  p99 95 ms (must and stretch met), all 90,105 accepted events stored; `/v1/predict` p95 65 ms, p99 112 ms with
  the client at 249.98 requests/s and 0 errors (must met, stretch p99 <= 100 ms missed). The BM-08 script fails a
  run whose client did not reach the rate, and the load runs now account by eventId over the corpus lines JMeter
  reports as sent (the earlier time-window and "first N lines" counts were wrong on a reused stack).

## Consequences

- Episode state is in memory: an episode open when the process stops is never CLOSED by it; after a restart the
  window warms up again and a persisting anomaly opens a new episode with a new id. The alerting service (week 12)
  must resolve alerts whose episode has had no update for a while.
- Hot swap, shadow scoring and rollback (FR-DET-07) and drift metrics (FR-DET-08) are "S" and move to week 17;
  `POST /v1/model/{version}/activate` arrives with them.
- After a cold start an instance cannot open an episode for 15 minutes (59 samples). Week 13 may train on partial
  windows too and lower `DETECTION_EPISODE_MIN_HISTORY`; this is part of the ML-09 improvement cycle.
