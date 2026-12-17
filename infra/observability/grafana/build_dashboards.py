"""Writes the provisioned Grafana dashboards (spec 12.3: dashboards as code), week 5 step B4.

    simulator\\.venv\\Scripts\\python infra\\observability\\grafana\\build_dashboards.py

The generated JSON files in dashboards/ are committed; Grafana loads them at start-up (provisioning). Change the
panels here, run the script, commit both. Each panel's queries are checked against live data by
bench/scripts/check_dashboards.py.
"""

# ruff: noqa: E501  (PromQL queries stay on one line, so they can be copied into Prometheus as they are)

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent / "dashboards"
PROM = {"type": "prometheus", "uid": "prometheus"}
SERVICES = "ingestion-gateway|detection-service|analytics-service|alerting-service"
# business endpoints only: probes and scrapes would hide the real latency
API = 'uri!~"/health.*|/metrics"'


def target(expr: str, legend: str, ref: str) -> dict:
    return {"datasource": PROM, "expr": expr, "legendFormat": legend, "refId": ref}


def panel(
    kind: str,
    title: str,
    targets: list[tuple[str, str]],
    x: int,
    y: int,
    w: int = 12,
    h: int = 8,
    unit: str = "short",
    description: str = "",
    **options,
) -> dict:
    p = {
        "type": kind,
        "title": title,
        "description": description,
        "datasource": PROM,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(e, legend, chr(ord("A") + i)) for i, (e, legend) in enumerate(targets)],
        "fieldConfig": {
            "defaults": {"unit": unit, **options.pop("defaults", {})},
            "overrides": [],
        },
        "options": dict(options),
    }
    if kind == "stat":
        p["options"] = {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "textMode": "value_and_name",
            **p["options"],
        }
    if kind == "timeseries":
        p["options"] = {
            "legend": {
                "displayMode": "table",
                "placement": "bottom",
                "calcs": ["lastNotNull", "max"],
            }
        }
    return p


def dashboard(uid: str, title: str, description: str, panels: list[dict]) -> dict:
    for i, p in enumerate(panels, start=1):
        p["id"] = i
    return {
        "uid": uid,
        "title": title,
        "description": description,
        "tags": ["telemetry-platform"],
        "timezone": "utc",
        "refresh": "10s",
        "time": {"from": "now-30m", "to": "now"},
        "schemaVersion": 39,
        "version": 1,
        "editable": False,
        "panels": panels,
    }


def platform_health() -> dict:
    """Golden signals for every service (spec 12.3): traffic, errors, latency, saturation."""
    return dashboard(
        "platform-health",
        "Platform health",
        "Golden signals of every service (spec 12.3). Source: each service's /metrics.",
        [
            panel(
                "stat",
                "Services up",
                [(f'up{{job=~"{SERVICES}"}}', "{{job}}")],
                0,
                0,
                w=24,
                h=4,
                description="1 = Prometheus could scrape the service in the last 5 s",
                defaults={
                    "mappings": [
                        {
                            "type": "value",
                            "options": {
                                "0": {"text": "DOWN", "color": "red"},
                                "1": {"text": "UP", "color": "green"},
                            },
                        }
                    ]
                },
                colorMode="background",
                graphMode="none",
            ),
            panel(
                "timeseries",
                "HTTP request rate",
                [
                    (
                        f"sum by (service, status) (rate(http_server_requests_seconds_count{{{API}}}[1m]))",
                        "{{service}} {{status}}",
                    )
                ],
                0,
                4,
                unit="reqps",
            ),
            panel(
                "timeseries",
                "HTTP 5xx ratio",
                [
                    (
                        f'sum by (service) (rate(http_server_requests_seconds_count{{{API},status=~"5.."}}[5m]))'
                        f" / sum by (service) (rate(http_server_requests_seconds_count{{{API}}}[5m]))",
                        "{{service}}",
                    )
                ],
                12,
                4,
                unit="percentunit",
                description="Alert rule of spec 12.4: gateway 5xx ratio above 1 % for 5 min",
            ),
            panel(
                "timeseries",
                "HTTP latency p95 / p99",
                [
                    (
                        f"histogram_quantile(0.95, sum by (le, service) (rate(http_server_requests_seconds_bucket{{{API}}}[5m])))",
                        "p95 {{service}}",
                    ),
                    (
                        f"histogram_quantile(0.99, sum by (le, service) (rate(http_server_requests_seconds_bucket{{{API}}}[5m])))",
                        "p99 {{service}}",
                    ),
                ],
                0,
                12,
                unit="s",
                description="Alert rule of spec 12.4: ingest p99 above 200 ms for 10 min",
            ),
            panel(
                "timeseries",
                "Gateway: rate-limited (429) and overloaded (503)",
                [
                    (
                        "sum(rate(gateway_requests_rate_limited_total[1m]))",
                        "rate limited",
                    ),
                    ("sum(rate(gateway_requests_overloaded_total[1m]))", "overloaded"),
                    ("sum(gateway_requests_in_flight)", "in flight (now)"),
                ],
                12,
                12,
                unit="short",
            ),
            panel(
                "timeseries",
                "CPU (cores)",
                [
                    (
                        'sum by (service) (process_cpu_usage{service=~"ingestion-gateway|analytics-service|alerting-service"}'
                        " * on (job, instance) system_cpu_count)",
                        "{{service}}",
                    ),
                    (
                        'rate(process_cpu_seconds_total{job="detection-service"}[1m])',
                        "detection-service",
                    ),
                ],
                0,
                20,
                unit="short",
            ),
            panel(
                "timeseries",
                "Memory",
                [
                    (
                        'sum by (service) (jvm_memory_used_bytes{service=~"ingestion-gateway|analytics-service|alerting-service"})',
                        "{{service}} (JVM)",
                    ),
                    (
                        'process_resident_memory_bytes{job="detection-service"}',
                        "detection-service (RSS)",
                    ),
                ],
                12,
                20,
                unit="bytes",
            ),
        ],
    )


def pipeline() -> dict:
    """Throughput, lag and freshness along simulator -> gateway -> detection -> analytics (spec 12.3)."""
    return dashboard(
        "pipeline",
        "Pipeline",
        "Events through every stage, consumer lag, scoring freshness (SLO-2), stage latencies (spec 12.2, 12.3).",
        [
            panel(
                "stat",
                "Accepted (gateway)",
                [("sum(gateway_events_accepted_total)", "accepted")],
                0,
                0,
                w=6,
                h=4,
                graphMode="none",
            ),
            panel(
                "stat",
                "Scored (detection)",
                [("sum(detection_events_scored_total)", "scored")],
                6,
                0,
                w=6,
                h=4,
                graphMode="none",
            ),
            panel(
                "stat",
                "Stored (analytics, new + duplicate)",
                [
                    (
                        "sum(analytics_rows_inserted_total) + sum(analytics_rows_duplicate_total)",
                        "stored",
                    )
                ],
                12,
                0,
                w=6,
                h=4,
                graphMode="none",
                description="Counters restart with each service, so compare them after a clean start",
            ),
            panel(
                "stat",
                "Dead-lettered (detection)",
                [("sum(detection_events_dead_lettered_total)", "dlq")],
                18,
                0,
                w=6,
                h=4,
                graphMode="none",
                defaults={
                    "thresholds": {
                        "mode": "absolute",
                        "steps": [
                            {"color": "green", "value": None},
                            {"color": "red", "value": 1},
                        ],
                    }
                },
                colorMode="background",
            ),
            panel(
                "timeseries",
                "Throughput per stage",
                [
                    (
                        "sum(rate(gateway_events_accepted_total[1m]))",
                        "gateway accepted",
                    ),
                    (
                        "sum(rate(detection_events_scored_total[1m]))",
                        "detection scored",
                    ),
                    (
                        "sum(rate(analytics_rows_inserted_total[1m]))",
                        "analytics inserted",
                    ),
                ],
                0,
                4,
                unit="ops",
            ),
            panel(
                "timeseries",
                "Rejected events by code",
                [
                    (
                        "sum by (code) (rate(gateway_events_rejected_total[1m]))",
                        "{{code}}",
                    )
                ],
                12,
                4,
                unit="ops",
            ),
            panel(
                "timeseries",
                "Consumer lag (records)",
                [
                    (
                        "sum(detection_consumer_lag_records)",
                        "detection (telemetry.raw.v1)",
                    ),
                    (
                        'sum(kafka_consumer_fetch_manager_records_lag{service="analytics-service"})',
                        "analytics-writer (telemetry.scored.v1)",
                    ),
                ],
                0,
                12,
                unit="short",
            ),
            panel(
                "timeseries",
                "Scoring delay: receivedAt to scored (SLO-2: p95 within 3 s)",
                [
                    (
                        "histogram_quantile(0.95, sum by (le) (rate(detection_scoring_delay_seconds_bucket[5m])))",
                        "p95",
                    ),
                    (
                        "histogram_quantile(0.50, sum by (le) (rate(detection_scoring_delay_seconds_bucket[5m])))",
                        "p50",
                    ),
                ],
                12,
                12,
                unit="s",
            ),
            panel(
                "timeseries",
                "Gateway Kafka publish latency",
                [
                    (
                        "histogram_quantile(0.99, sum by (le) (rate(gateway_kafka_publish_seconds_bucket[5m])))",
                        "p99",
                    ),
                    (
                        "histogram_quantile(0.50, sum by (le) (rate(gateway_kafka_publish_seconds_bucket[5m])))",
                        "p50",
                    ),
                ],
                0,
                20,
                w=8,
                unit="s",
            ),
            panel(
                "timeseries",
                "Detection time per micro-batch and stage (p95)",
                [
                    (
                        "histogram_quantile(0.95, sum by (le, stage) (rate(detection_inference_duration_seconds_bucket[5m])))",
                        "{{stage}}",
                    )
                ],
                8,
                20,
                w=8,
                unit="s",
            ),
            panel(
                "timeseries",
                "Analytics insert batch (p95)",
                [
                    (
                        'histogram_quantile(0.95, sum by (le) (rate(analytics_insert_batch_seconds_bucket{outcome="success"}[5m])))',
                        "p95",
                    )
                ],
                16,
                20,
                w=8,
                unit="s",
            ),
        ],
    )


def alerting() -> dict:
    """Alerting service (week 12, FR-ALR, spec 12.3): alerts raised, operator actions, outbox and notifications."""
    return dashboard(
        "alerting",
        "Alerting",
        "Alerts from anomaly episodes (FR-ALR-01..07): how they are raised, what operators do, and whether the "
        "outbox and the webhook keep up. Source: alerting-service /metrics.",
        [
            panel(
                "timeseries",
                "Episode records applied, by outcome",
                [
                    (
                        "sum by (outcome) (increase(alerting_episode_records_total[5m]))",
                        "{{outcome}}",
                    )
                ],
                0,
                0,
                description="raised / raised_suppressed = new alert; updated; ignored = repeat (idempotency); dead_lettered",
            ),
            panel(
                "timeseries",
                "Timeline entries, by type",
                [
                    (
                        "sum by (type) (increase(alerting_timeline_entries_total[5m]))",
                        "{{type}}",
                    )
                ],
                12,
                0,
                description="every state change and operator command (audit trail, FR-ALR-02/03)",
            ),
            panel(
                "timeseries",
                "Alert raise delay (SLO-4: alert visible within 5 s)",
                [
                    (
                        "histogram_quantile(0.95, sum by (le) (rate(alerting_raise_delay_seconds_bucket[5m])))",
                        "p95",
                    ),
                    (
                        "histogram_quantile(0.50, sum by (le) (rate(alerting_raise_delay_seconds_bucket[5m])))",
                        "p50",
                    ),
                ],
                0,
                8,
                w=8,
                unit="s",
                description="from detection publishing the opening record to the alert being stored",
            ),
            panel(
                "timeseries",
                "Outbox: pending rows and oldest age",
                [
                    (
                        'max(alerting_outbox_pending{service="alerting-service"})',
                        "pending rows",
                    ),
                    (
                        'max(alerting_outbox_oldest_age_seconds{service="alerting-service"})',
                        "oldest age (s)",
                    ),
                ],
                8,
                8,
                w=8,
                description="FR-ALR-05: rows wait here until Kafka has them; a growing age means Kafka is unreachable",
            ),
            panel(
                "timeseries",
                "Outbox publish delay (p95)",
                [
                    (
                        "histogram_quantile(0.95, sum by (le) (rate(alerting_outbox_publish_delay_seconds_bucket[5m])))",
                        "p95",
                    )
                ],
                16,
                8,
                w=8,
                unit="s",
            ),
            panel(
                "timeseries",
                "Webhook notifications, by outcome",
                [
                    (
                        "sum by (outcome) (increase(alerting_notifications_total[5m]))",
                        "{{outcome}}",
                    )
                ],
                0,
                16,
                w=8,
                description="FR-ALR-06: sent, failed (retried with backoff), gave_up (after 10 attempts)",
            ),
            panel(
                "timeseries",
                "Feedback labels, by label",
                [
                    (
                        "sum by (label) (increase(alerting_feedback_labels_total[1h]))",
                        "label {{label}}",
                    )
                ],
                8,
                16,
                w=8,
                description="operator overrides: 0 = false positive, 1 = confirmed (feedback.label.v1)",
            ),
            panel(
                "stat",
                "Open alert streams (SSE)",
                [
                    (
                        'max(alerting_sse_connections{service="alerting-service"})',
                        "connections",
                    )
                ],
                16,
                16,
                w=8,
                graphMode="none",
            ),
        ],
    )


def main() -> None:
    OUT.mkdir(exist_ok=True)
    for name, board in (
        ("platform-health", platform_health()),
        ("pipeline", pipeline()),
        ("alerting", alerting()),
    ):
        (OUT / f"{name}.json").write_text(json.dumps(board, indent=2) + "\n", encoding="utf-8", newline="\n")
        print(f"wrote {OUT / name}.json ({len(board['panels'])} panels)")


if __name__ == "__main__":
    main()
