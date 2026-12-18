# telemetry-contracts

The shared **published language** of the platform (spec 7.1): the schemas every service agrees on.
It contains data shapes only, never business logic.

| Path | What it is |
|------|------------|
| `schemas/telemetry-batch.1.0.json` | JSON Schema (draft 2020-12) of the ingest request body. Normative, copied from spec 8.1. |
| `examples/valid-batch.json` | The example payload of spec 8.1. Must always validate. |
| `examples/invalid-cases.json` | Table of broken variants of the valid example, each with the layer that must reject it. |
| `schemas/telemetry-raw-event.1.0.json` | Value of one Kafka record on `telemetry.raw.v1` (spec 8.3): one accepted event plus `receivedAt`, `agentId`, `batchId`. |
| `examples/raw-event.json` | Example record of `telemetry.raw.v1`. Must always validate. |
| `schemas/telemetry-scored-event.1.0.json` | Value of one Kafka record on `telemetry.scored.v1` (spec 8.3, FR-DET-03): one raw record plus `prediction` and `scoredAt`. |
| `examples/scored-event.json` | Example record of `telemetry.scored.v1` (pass-through stub values). Must always validate. |
| `schemas/telemetry-rejected-event.1.0.json` | Value of one Kafka record on `telemetry.rejected.v1` (spec 8.3, FR-ING-07): one rejected event with its reason code. |
| `examples/rejected-event.json` | Example record of `telemetry.rejected.v1`. Must always validate. |
| `openapi/analytics-api.yaml` | OpenAPI 3.1 of the analytics query API (spec 8.2), 1.0.0 (week 14): summary, fleet overview, service and instance series with automatic granularity, anomaly feed and counts, top-N; Q1-Q7 mapping of spec 13.2 in its description. |
| `schemas/ground-truth-incident.1.0.json` | One line of the simulator's `incidents.jsonl` (FR-SIM-04, spec 9.1-9.2), read by the evaluation harness. |
| `examples/ground-truth-incident.json` | Example incident (an S7 cascade over two services). Must always validate. |
| `schemas/anomaly-episode.1.0.json` | Value of one Kafka record on `anomaly.episode.v1` (spec 8.3, FR-DET-04): an episode OPENED, UPDATED or CLOSED. |
| `examples/anomaly-episode.json` | Example record of `anomaly.episode.v1`. Must always validate. |
| `openapi/detection-api.yaml` | OpenAPI 3.1 of the detection service (spec 8.2): `POST /v1/predict`, `GET /v1/model`. |
| `schemas/alert-state-changed.1.0.json` | Value of one Kafka record on `alert.state-changed.v1` (spec 8.3, FR-ALR-05): one entry of an alert's timeline (raised, state change, confirmation). |
| `examples/alert-state-changed.json` | Example record of `alert.state-changed.v1`. Must always validate. |
| `schemas/feedback-label.1.0.json` | Value of one Kafka record on `feedback.label.v1` (spec 7.5, 8.3): an operator's corrected label over an episode's time range. |
| `examples/feedback-label.json` | Example record of `feedback.label.v1`. Must always validate. |
| `openapi/alerting-api.yaml` | OpenAPI 3.1 of the alerting service (spec 8.2, FR-ALR-03, 07): alerts, acknowledge, override, suppressions, SSE stream. |

## Kafka record of `telemetry.raw.v1` (produced by the ingestion gateway)

- **Key:** `resource.instanceId` (UTF-8 string), so all events of one instance stay in order on one partition.
- **Value:** UTF-8 JSON matching `telemetry-raw-event.1.0.json`. The event fields are copied unchanged from the request,
  except `timestamp`, which is always in UTC (FR-ING-04): one sent with an offset (`+02:00`) arrives as the same instant
  with `Z` and the same number of fraction digits; one already in UTC is kept exactly as sent.
- **Headers (spec 8.3 envelope):** `event-type` = `TelemetryReceived`, `schema-version` = `1.0`,
  `produced-at` (RFC 3339, UTC), `producer` = `ingestion-gateway/<version>`. `traceparent` is added with OpenTelemetry in week 5.

## Rules

1. **Contracts first.** Change the schema before changing code (spec principle 5).
2. **No breaking change without a version bump.** Adding a required field or tightening a limit means a new file `telemetry-batch.1.1.json` or `2.0.json`, never an edit of `1.0`.
3. The gateway (Java) and the simulator (Python) test against these same files, so the two sides cannot drift apart (risk R-08).
4. **Patterns are ECMA-262**, as JSON Schema requires: `$` means the very end of the text. Java's and Python's regex engines
   also let `$` match before a final newline, so `"checkout-api-07\n"` would pass `^[A-Za-z0-9]...$`. Every validator of these
   schemas must read `$` as the true end (the gateway and the Python tests translate it to `\z` / `\Z`).

## What JSON Schema cannot check

These rules of spec 8.1 are applied by code after schema validation, one event at a time:

| Rule | Rejection code |
|------|----------------|
| timestamp older than 24 h or more than 5 min in the future | `TIMESTAMP_OUT_OF_RANGE` |
| `memoryUsedBytes` greater than `memoryLimitBytes` | `SEMANTIC_VIOLATION` |
| a metric too large for a 64-bit float (e.g. `1e400`, which parsers turn into Infinity; FR-ING-04) | `SEMANTIC_VIOLATION` |
| duplicate `eventId` inside one batch | `DUPLICATE_EVENT_ID` |
| `serviceName` not in the agent's allow-list | `SERVICE_NOT_PERMITTED` |
| any schema violation of the event | `SCHEMA_VIOLATION` |

## Kafka record of `telemetry.rejected.v1` (produced by the ingestion gateway)

- **One record per rejected event** of a batch whose envelope was valid (a batch rejected as a whole with 400/401/403/413/415
  produces no record: there is no trustworthy event to report).
- **Key:** `agentId` (spec 8.3), so the audit trail of one agent stays in order.
- **Value:** UTF-8 JSON matching `telemetry-rejected-event.1.0.json`: `index`, `eventId`, `code`, `message` exactly as in the 202
  response's `rejections` list, plus `agentId`, `batchId`, `receivedAt`, and `event` = the event exactly as sent.
  Consumers must treat `event` and `eventId` as untrusted input.
- **Headers:** `event-type` = `TelemetryRejected`, `schema-version` = `1.0`, `produced-at`, `producer` = `ingestion-gateway/<version>`.

## Kafka record of `telemetry.scored.v1` (produced by the detection service)

- **Key:** `resource.instanceId`, same as the raw topic.
- **Value:** UTF-8 JSON matching `telemetry-scored-event.1.0.json`: the raw record unchanged, plus
  `prediction` = `{probability, isAnomaly, threshold, modelVersion, featureSetVersion, warmup}` and `scoredAt`.
- **Headers:** `event-type` = `TelemetryScored`, `schema-version` = `1.0`, `produced-at`, `producer` = `detection-service/<version>`;
  `traceparent` is copied from the raw record when present.
- The pass-through stub (until weeks 9-13) always sends `probability` 0.0, `isAnomaly` false, `threshold` 0.5,
  `modelVersion` `stub-0`, `featureSetVersion` `none`, `warmup` false.

## Ground truth: `incidents.jsonl` (written by the simulator)

One JSON object per line matching `ground-truth-incident.1.0.json`, sorted by `onset`, then `incidentId`.
Rules the schema cannot express (the simulator tests check them on generated data):

- For the incident and for every instance: `onset` < `failure` < `recovery`; `failure` is null exactly when
  `selfHealing` is true. Incident `onset` = earliest instance onset, `failure` = earliest instance failure,
  `recovery` = latest instance recovery.
- S1-S6 affect exactly one instance; S7 affects the instances of at least 2 services, `serviceName` = the root service.
- One instance is never in two incidents whose windows `[onset, recovery + 10 min]` overlap.
- `rampSeconds` lies in the scenario's ramp range (spec 9.1): S1 10-30 min, S2 5-20, S3 5-20, S4 5-25, S5 5-20,
  S6 5-30, S7 10-30.

## Offline dataset rows (simulator `generate`, spec 9.1-9.2)

One row per kept sample, columns in this order (database names of spec 8.4 where they overlap):
`event_time`, `event_id`, `instance_id`, `service_name`, `environment`, `region`, `interval_seconds`, the 12 metric
columns, then the ground truth:

| Column | Meaning |
|--------|---------|
| `label` | 1 when the event lies in `[onset + 2 min, recovery]` of an incident of its instance, else 0 (spec 9.2). |
| `label_excluded` | true in the 2-min grace zone `[onset, onset + 2 min)` and the 10-min buffer `(recovery, recovery + 10 min]`: excluded from event-level metrics. `label` is 0 there. |
| `scenario` | `S1`..`S7` inside an incident window (grace zone and buffer included), else `B1`..`B3` inside a benign confounder episode, else empty. |
| `incident_id` | `incidentId` of that incident, else empty. |
| `delay_ms` | B5: 0, or how late the agent delivers this event (live mode sends it that much later). |
| `duplicate` | B5: true when the agent delivers this event twice (live mode sends it again in a later batch). The row itself appears once. |

## Dead-letter record of `telemetry.raw.v1.dlq`

A raw record the detection service cannot process is copied there unchanged (same key, value and headers), with extra headers
`dlq-error` (reason), `dlq-attempts`, `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset` (spec 8.3: "original record plus error and attempt count").

## Kafka record of `anomaly.episode.v1` (produced by the detection service)

- **Key:** `subject.instanceId`, so the records of one instance's episodes stay in order.
- **Value:** UTF-8 JSON matching `anomaly-episode.1.0.json`. `episodeId` is a UUIDv5 of (instanceId, eventId of the
  opening sample): processing the same input again yields the same id. Delivery is at-least-once (records are published
  before the consumer offsets are committed), so consumers must be idempotent on (`episodeId`, `type`, `triggerEventId`).
- **Headers:** `event-type` = `AnomalyEpisodeOpened` / `AnomalyEpisodeUpdated` / `AnomalyEpisodeClosed`, `schema-version` =
  `1.0`, `produced-at`, `producer` = `detection-service/<version>`, `traceparent` of the scoring span.

## Kafka records of the alerting service (`alert.state-changed.v1`, `feedback.label.v1`)

- **Keys:** `alertId` for `alert.state-changed.v1` (one alert's entries stay in order), `subject.instanceId` for
  `feedback.label.v1` (spec 8.3).
- **Values:** UTF-8 JSON matching `alert-state-changed.1.0.json` and `feedback-label.1.0.json`. Both are written to the
  alerting database's outbox in the same transaction as the change they describe, then published by a relay
  (FR-ALR-05): at-least-once, so consumers de-duplicate on `timelineId` and `labelId`.
- **Headers:** `event-type` = the record's `eventType` (state changes) or `FeedbackLabelCreated` (labels),
  `schema-version` = `1.0`, `produced-at`, `producer` = `alerting-service/<version>`.
