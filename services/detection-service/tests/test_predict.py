"""POST /v1/predict (FR-DET-05, libs/telemetry-contracts/openapi/detection-api.yaml)."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from datetime import UTC, datetime

import pytest
from conftest import CONTRACTS

from detection_service import scoring
from detection_service.http_api import HttpApi, LoopHealth
from detection_service.metrics import DetectionMetrics
from detection_service.scoring import handle_predict, load_predict_validator

NOW = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def validator():
    return load_predict_validator(CONTRACTS)


@pytest.fixture
def event() -> dict:
    batch = json.loads((CONTRACTS / "examples" / "valid-batch.json").read_text(encoding="utf-8"))
    return batch["events"][0]


def body(events: list[dict]) -> bytes:
    return json.dumps({"events": events}).encode()


def test_scores_every_event_in_order(validator, event):
    second = dict(event, eventId="0192f3a4-5b6c-7d8e-9f01-23456789abcd")
    status, answer = handle_predict(body([event, second]), validator, NOW)
    assert status == 200
    assert answer["scoredAt"] == "2026-11-30T12:00:00.000Z"
    assert [p["eventId"] for p in answer["predictions"]] == [event["eventId"], second["eventId"]]
    assert answer["predictions"][0]["prediction"] == scoring.stub_prediction()


def test_each_prediction_stays_with_its_event(validator, event, monkeypatch):
    events = [dict(event, eventId=f"0192f3a4-5b6c-7d8e-9f01-23456789ab{i:02d}") for i in range(5)]
    by_position = [dict(scoring.stub_prediction(), probability=i / 10) for i in range(5)]
    monkeypatch.setattr(scoring, "predict", lambda batch: by_position[: len(batch)])
    _, answer = handle_predict(body(events), validator, NOW)
    pairs = [(p["eventId"][-2:], p["prediction"]["probability"]) for p in answer["predictions"]]
    assert pairs == [(f"{i:02d}", i / 10) for i in range(5)]


def test_one_code_path_with_the_consumer(validator, event, raw_example, monkeypatch):
    """FR-DET-05: change the scoring function once, both the consumer and the endpoint follow."""
    marked = dict(scoring.stub_prediction(), probability=0.75, isAnomaly=True)
    monkeypatch.setattr(scoring, "predict", lambda events: [marked for _ in events])
    _, answer = handle_predict(body([event]), validator, NOW)
    assert answer["predictions"][0]["prediction"] == marked
    assert scoring.score(raw_example, NOW)["prediction"] == marked


@pytest.mark.parametrize(
    ("raw", "status", "detail"),
    [
        (b"{not json", 400, "not UTF-8 JSON"),
        (b'{"events": []}', 400, "/events"),
        (b'{"batch": []}', 400, "batch"),
        (b"x" * (256 * 1024 + 1), 413, "larger than"),
    ],
    ids=["not-json", "no-events", "unknown-field", "too-large"],
)
def test_bad_requests_are_problem_details(validator, raw, status, detail):
    code, answer = handle_predict(raw, validator, NOW)
    assert code == status
    assert answer["status"] == status
    assert detail in answer["detail"]


def test_limits_of_the_contract(validator, event):
    assert handle_predict(body([event] * 100), validator, NOW)[0] == 200
    assert handle_predict(body([event] * 101), validator, NOW)[0] == 400
    broken = json.loads(json.dumps(event))
    broken["metrics"]["cpuUsagePercent"] = 150
    status, answer = handle_predict(body([broken]), validator, NOW)
    assert status == 400
    assert "/events/0/metrics/cpuUsagePercent" in answer["detail"]


def _chunked_post(port: int, payload: bytes, chunk: int = 1000) -> tuple[int, bytes]:
    """POST with Transfer-Encoding: chunked, as Java's HttpClient sends a streamed body (found in week 7)."""
    import socket

    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        head = (
            "POST /v1/predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
            "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        )
        s.sendall(head.encode())
        for i in range(0, len(payload), chunk):
            part = payload[i : i + chunk]
            s.sendall(f"{len(part):x}\r\n".encode() + part + b"\r\n")
        s.sendall(b"0\r\n\r\n")
        answer = b""
        while data := s.recv(65536):
            answer += data
    status = int(answer.split(b" ", 2)[1])
    return status, answer.split(b"\r\n\r\n", 1)[1]


def test_chunked_request_bodies_are_read(validator, event):
    api = HttpApi(
        "127.0.0.1", 0, LoopHealth(), DetectionMetrics("stub-0", "none").registry,
        lambda raw: handle_predict(raw, validator, NOW),
    ).start()  # fmt: skip
    try:
        status, answer = _chunked_post(api.port, body([event] * 3), chunk=700)
        assert status == 200
        assert len(json.loads(answer)["predictions"]) == 3
        status, _ = _chunked_post(api.port, b"x" * (256 * 1024 + 10), chunk=64 * 1024)
        assert status == 413
    finally:
        api.stop()


def test_one_connection_serves_several_requests(validator, event):
    """Keep-alive (HTTP/1.1): B0 reuses connections; an HTTP/1.0 server closed them (week 7 finding)."""
    import http.client

    api = HttpApi(
        "127.0.0.1", 0, LoopHealth(), DetectionMetrics("stub-0", "none").registry,
        lambda raw: handle_predict(raw, validator, NOW),
    ).start()  # fmt: skip
    try:
        conn = http.client.HTTPConnection("127.0.0.1", api.port, timeout=5)
        for _ in range(3):
            conn.request(
                "POST", "/v1/predict", body=body([event]), headers={"Content-Type": "application/json"}
            )
            answer = conn.getresponse()
            assert answer.status == 200
            assert answer.version == 11
            answer.read()
        sock = conn.sock
        assert sock is not None, "the server kept the connection open"
        conn.request("GET", "/health/live")
        assert conn.getresponse().status in (200, 503)
        assert conn.sock is sock, "same socket for every request"
        conn.close()
    finally:
        api.stop()


def test_over_http_with_latency_metric(validator, event):
    metrics = DetectionMetrics("stub-0", "none")

    def predict(raw: bytes):
        status, answer = handle_predict(raw, validator, NOW)
        metrics.predict_timer(status).observe(0.001)
        return status, answer

    api = HttpApi("127.0.0.1", 0, LoopHealth(), metrics.registry, predict).start()
    url = f"http://127.0.0.1:{api.port}/v1/predict"
    try:
        request = urllib.request.Request(
            url, data=body([event]), headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=5) as r:  # noqa: S310 - local test server
            assert r.status == 200
            assert r.headers["Content-Type"] == "application/json"
            assert json.loads(r.read())["predictions"][0]["eventId"] == event["eventId"]
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(urllib.request.Request(url, data=b"{"), timeout=5)
        assert err.value.code == 400
        assert err.value.headers["Content-Type"] == "application/problem+json"
        with pytest.raises(urllib.error.HTTPError) as err:
            other = f"http://127.0.0.1:{api.port}/v1/other"
            urllib.request.urlopen(urllib.request.Request(other, data=b"{}"), timeout=5)
        assert err.value.code == 404
    finally:
        api.stop()
    text = metrics.registry.get_sample_value(
        "detection_predict_duration_seconds_count", {"service": "detection-service", "status": "200"}
    )
    assert text == 1.0
