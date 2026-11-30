"""Probes, /metrics and JSON logs, without Kafka (spec 8.2, 12.1, 12.2, NFR-OBS-01)."""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request

import pytest
from prometheus_client import generate_latest

from detection_service import logs
from detection_service.http_api import HttpApi, LoopHealth
from detection_service.metrics import DetectionMetrics


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def server():
    clock = FakeClock()
    health = LoopHealth(stale_after_s=30, clock=clock)
    metrics = DetectionMetrics("stub-0", "none")
    api = HttpApi("127.0.0.1", 0, health, metrics.registry).start()
    yield api, health, metrics, clock
    api.stop()


def get(api: HttpApi, path: str) -> tuple[int, str, str]:
    url = f"http://127.0.0.1:{api.port}{path}"
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            return r.status, r.headers["Content-Type"], r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers["Content-Type"], e.read().decode()


def test_probes_follow_the_loop(server):
    api, health, _, clock = server
    assert get(api, "/health/live")[0] == 503, "no loop turn yet: not live"
    health.turned()
    assert get(api, "/health/live")[::2] == (200, '{"status": "UP"}')
    assert get(api, "/health/ready")[0] == 503, "not subscribed yet: not ready"
    health.subscribed = True
    assert get(api, "/health/ready")[0] == 200
    clock.now += 31  # the loop is stuck
    assert get(api, "/health/live")[0] == 503
    assert get(api, "/health/ready")[0] == 503


def test_unknown_path_is_404(server):
    assert get(server[0], "/v1/nothing")[0] == 404


def test_metrics_endpoint_serves_the_catalogue(server):
    api, _, metrics, _ = server
    metrics.consumed.inc(3)
    metrics.stage["score"].observe(0.002)
    status, content_type, body = get(api, "/metrics")
    assert status == 200 and content_type.startswith("text/plain")
    assert 'detection_events_consumed_total{service="detection-service"} 3.0' in body
    for name in (
        "detection_events_scored_total",
        "detection_events_dead_lettered_total",
        "detection_predictions_positive_total",
        "detection_events_warmup_total",
        "detection_batch_size_count",
        "detection_consumer_lag_records",
        "detection_scoring_delay_seconds_count",
    ):
        assert name + '{service="detection-service"' in body, name
    assert 'detection_inference_duration_seconds_count{service="detection-service",stage="score"} 1.0' in body
    model_labels = 'feature_set_version="none",model_version="stub-0",service="detection-service"'
    assert "detection_model_info{" + model_labels + "} 1.0" in body


def test_each_service_has_its_own_registry():
    a, b = DetectionMetrics("stub-0", "none"), DetectionMetrics("stub-0", "none")
    a.consumed.inc()
    text = generate_latest(b.registry).decode()
    assert 'detection_events_consumed_total{service="detection-service"} 0.0' in text


def test_logs_are_one_json_object_per_line_in_ecs_shape():
    formatter = logs.EcsJsonFormatter()
    record = logging.LogRecord("detection_service", logging.WARNING, __file__, 1, "lag %d", (42,), None)
    record.trace_id, record.span_id = "0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331"
    line = formatter.format(record)
    assert "\n" not in line
    doc = json.loads(line)
    assert doc["log"] == {"level": "WARNING", "logger": "detection_service"}
    assert doc["message"] == "lag 42"
    assert doc["service"] == {"name": "detection-service", "version": "0.1.0"}
    assert doc["trace_id"] == "0af7651916cd43dd8448eb211c80319c"
    assert doc["@timestamp"].endswith("Z")


def test_exceptions_stay_on_one_line():
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        record = logging.LogRecord("x", logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    line = logs.EcsJsonFormatter().format(record)
    assert "\n" not in line and "ValueError: boom" in json.loads(line)["error"]["stack_trace"]


def test_configure_installs_the_json_formatter():
    logs.configure()
    try:
        assert isinstance(logging.getLogger().handlers[0].formatter, logs.EcsJsonFormatter)
    finally:
        logging.getLogger().handlers.clear()
