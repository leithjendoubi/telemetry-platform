# detection-service

**v1 (week 11, ADR-0019).** Scores every telemetry event with the registered model, publishes the result to
`telemetry.scored.v1`, and publishes anomaly episodes (opened, updated, closed) to `anomaly.episode.v1`.

Python 3.12, confluent-kafka, FastAPI + uvicorn, scikit-learn (spec 6.5). Record shapes: `libs/telemetry-contracts`
(`telemetry-raw-event.1.0.json` in; `telemetry-scored-event.1.0.json` and `anomaly-episode.1.0.json` out; HTTP:
`openapi/detection-api.yaml`). Features: the shared `libs/telemetry-features` (the same code that trained the model).

## What it does

```
start: load the model from the registry, verify it (hashes, feature set, library versions)  -- refused? exit 3
loop:  micro-batch = up to 64 records, or what arrived within 20 ms of the first
       -> check each against the raw contract (broken -> telemetry.raw.v1.dlq with the reason)
       -> put each sample in its instance's window (60 samples, 15 min)
       -> feature set v1 for all of them -> ONE predict_proba call
       -> per event: scored record -> telemetry.scored.v1 (key = instanceId)
                     episode policy (3 of 5 positive opens, none of 8 closes) -> anomaly.episode.v1 when it changes
       -> wait until Kafka acknowledged all outputs -> commit the input offsets
```

- **Model** (FR-DET-06): `DETECTION_REGISTRY_DIR/<name>/<version>/` with `manifest.json`, `pipeline.joblib`,
  `baseline_table.parquet`. Every file's SHA-256 is checked *before* the pickle is opened; the feature-set version and
  the 62 feature names must equal the installed feature library; scikit-learn, NumPy, SciPy, joblib and
  telemetry-features must be the versions the model was trained with (`requirements.lock` pins them). A `STAGED`
  model loads only with `DETECTION_ALLOW_STAGED=true` (compose and CI, until the week-13 gate).
- **Windows**: per instance, timestamps strictly increasing. A late or duplicate sample is still scored (on the older
  samples plus itself) but not stored, and it never moves an episode. A gap of more than 5 minutes restarts the
  window. The first 20 samples after a (re)start are `warmup=true` (FR-DET-09).
- **Episodes** count only predictions of a full window (60 samples): the model was trained on full windows, and the
  week-11 smoke test showed that partial windows right after a restart opened false episodes. `episodeId` is derived
  from the instance and the opening event, so a replay after a crash gives the same id. Each record names the three
  key metrics that deviate most from the instance's recent samples.
- **At-least-once:** offsets are committed only after the outputs are stored. If Kafka refuses an output, the
  service stops without committing and exits with code 1; on restart it re-reads from the last commit.
- **One thread** for NumPy/OpenMP (`threadpool_limits(1)`, `OMP_NUM_THREADS=1`): small batches are faster that way.

## HTTP (port 8084)

| Path | What |
|------|------|
| `GET /health/live` | the loop turned in the last 30 s |
| `GET /health/ready` | live and subscribed (only reachable with a verified model) |
| `GET /metrics` | Prometheus, see below |
| `POST /v1/predict` | up to 100 events, scored with the consumer's code; its own windows, no episodes; requests waiting at the same time are scored together by one scoring thread |
| `GET /v1/model` | name, version, status, threshold, library versions and file hashes of the loaded model |

Metrics: `detection_events_consumed_total`, `_scored_total`, `_dead_lettered_total`, `_warmup_total`,
`detection_predictions_positive_total`, `detection_batch_size`, `detection_inference_duration_seconds{stage=parse|
window|features|model|publish}` (stage `model` = LAT-MODEL, BM-07), `detection_inference_latency_seconds` (LAT-INF
per event, BM-08), `detection_predict_duration_seconds{status}`, `detection_scoring_delay_seconds`,
`detection_samples_out_of_order_total`, `detection_window_cold_starts_total`, `detection_window_instances`,
`detection_episodes_open`, `detection_episode_events_total{type}`, `detection_consumer_lag_records`,
`detection_model_info{model_version,feature_set_version}`. Counters move only after the offsets are committed.

Traces (ADR-0013): one CONSUMER span per record, child of its `traceparent`, starting when the record was consumed
(its duration is the record's LAT-INF); scored and episode records carry the span's traceparent.

## Settings (environment variables)

| Variable | Default |
|----------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` (`kafka:19092` inside compose) |
| `DETECTION_GROUP_ID` | `detection` |
| `DETECTION_INPUT_TOPIC` / `_OUTPUT_TOPIC` / `_DLQ_TOPIC` / `_EPISODE_TOPIC` | `telemetry.raw.v1` / `telemetry.scored.v1` / `telemetry.raw.v1.dlq` / `anomaly.episode.v1` |
| `DETECTION_MAX_BATCH` / `DETECTION_BATCH_WAIT_S` | `64` / `0.02` |
| `DETECTION_REGISTRY_DIR` | the repository's `ml/registry` (`/app/registry` in the image) |
| `DETECTION_MODEL_NAME` / `DETECTION_MODEL_VERSION` | `telemetry-anomaly` / `1.0.0-rc.2` |
| `DETECTION_ALLOW_STAGED` | `false` |
| `DETECTION_EPISODE_MIN_HISTORY` | `59` (samples before a prediction for it to count in the episode policy) |
| `DETECTION_MAX_INSTANCES` | `10000` |
| `DETECTION_HTTP_PORT` | `8084` (`0` = no HTTP) |
| `CONTRACTS_DIR` | the repository's `libs/telemetry-contracts` |

## Set up, test, run (PowerShell, from this folder)

```powershell
py -3.12 -m venv .venv                                                                   # once
.venv\Scripts\python -m pip install -c requirements.lock -e ..\..\libs\telemetry-features -e ".[dev]"   # once

.venv\Scripts\python -m pytest -q        # the Kafka tests need the compose Kafka running
$env:DETECTION_ALLOW_STAGED = "true"; .venv\Scripts\python -m detection_service      # until Ctrl+C
$env:DETECTION_ALLOW_STAGED = "true"; .venv\Scripts\python -m detection_service.benchmark --repeats 300   # BM-07
```

## Tests

| File | What it proves |
|------|----------------|
| `tests/test_registry.py` | the registered rc.1 loads; swapped or changed files, wrong feature set or names, other library versions, unservable status and unsafe names are refused (a swapped pickle is never opened); the process exits with code 3 |
| `tests/test_detection_core.py` | warm-up flags, bounded windows, causal scoring of late samples, gap restart, LRU; **live scores = training-path scores on the real model**; golden feature rows; one `predict_proba` per micro-batch (float32); the 20-ms batch window against a consumer that behaves like librdkafka; explanations; episode open/close/replay/peak; full-window rule |
| `tests/test_predict.py` | `/v1/predict` uses the consumer's scorer; concurrent requests are batched yet each answered as if alone; a failing batch fails only its requests; contract limits; problem details; keep-alive and chunked bodies; `/v1/model` |
| `tests/test_lock.py` | the serving lock pins the training lock's ML library versions |
| `tests/test_observability.py`, `tests/test_tracing.py`, `tests/test_scoring.py` | probes, metric catalogue, JSON logs, trace context, input checks, settings |
| `tests/test_kafka_flow.py` | against the compose Kafka on throw-away topics: N raw records give N scored records, poison to the DLQ, offsets committed only after the outputs, micro-batches of at most 64, one LAT-INF observation per record; an anomalous series opens and closes exactly one episode |

The Kafka tests are **skipped** (not failed) when Kafka is not reachable on `localhost:9092`; `pytest -rs` shows why.
