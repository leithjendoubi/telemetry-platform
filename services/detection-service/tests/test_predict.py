"""POST /v1/predict and GET /v1/model (FR-DET-05, 06; libs/telemetry-contracts/openapi/detection-api.yaml)."""

from __future__ import annotations

import http.client
import json
import socket
import threading
from datetime import UTC, datetime

import pytest
from conftest import CONTRACTS, REGISTERED, REGISTRY, events_of, series

from detection_service.api import HttpApi, LoopHealth, create_app
from detection_service.metrics import DetectionMetrics
from detection_service.predict import HttpPredictor
from detection_service.registry import load_verified
from detection_service.scorer import Scorer
from detection_service.scoring import handle_predict, load_predict_validator

NOW = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)


def now() -> datetime:
    return NOW


@pytest.fixture(scope="module")
def validator():
    return load_predict_validator(CONTRACTS)


@pytest.fixture(scope="module")
def model():
    return load_verified(REGISTRY, *REGISTERED, allow_staged=True, loaded_at=NOW)


@pytest.fixture
def event() -> dict:
    batch = json.loads((CONTRACTS / "examples" / "valid-batch.json").read_text(encoding="utf-8"))
    return batch["events"][0]


def body(events: list[dict]) -> bytes:
    return json.dumps({"events": events}).encode()


def fixed(probability: float = 0.0):
    prediction = {
        "probability": probability,
        "isAnomaly": False,
        "threshold": 0.5,
        "modelVersion": "m",
        "featureSetVersion": "v1",
        "warmup": False,
    }
    return lambda events: [dict(prediction) for _ in events]


def test_each_prediction_stays_with_its_event(validator, event):
    events = [dict(event, eventId=f"0192f3a4-5b6c-7d8e-9f01-23456789ab{i:02d}") for i in range(5)]

    def by_position(batch):
        return [dict(fixed()([0])[0], probability=i / 10) for i in range(len(batch))]

    status, answer = handle_predict(body(events), validator, by_position, now)
    assert status == 200 and answer["scoredAt"] == "2026-11-30T12:00:00.000Z"
    pairs = [(p["eventId"][-2:], p["prediction"]["probability"]) for p in answer["predictions"]]
    assert pairs == [(f"{i:02d}", i / 10) for i in range(5)]


def test_one_code_path_with_the_consumer(model, validator):
    """FR-DET-05: the endpoint scores with the consumer's Scorer, so a sequence of requests for one
    instance gives the predictions the consumer gives for the same records."""
    raw, times = series(40, spike_from=30)
    envelope = ("receivedAt", "agentId", "batchId")
    events = [{k: v for k, v in e.items() if k not in envelope} for e in events_of(raw, times)]
    consumer, _ = Scorer(model).score(events)
    endpoint = HttpPredictor(model, validator, DetectionMetrics("m", "v1"), now)
    answers = [endpoint(body(events[i : i + 10])) for i in range(0, 40, 10)]
    assert all(status == 200 for status, _ in answers)
    predicted = [p["prediction"] for _, a in answers for p in a["predictions"]]
    assert predicted == [s.prediction for s in consumer]
    assert predicted[-1]["modelVersion"] == "1.0.0-rc.1" and predicted[0]["warmup"]


def test_concurrent_requests_are_micro_batched(model, validator):
    """FR-DET-02 for the endpoint (week-11 BM-08 finding): requests waiting at the same time are scored with
    one predict_proba call, and each still gets the predictions of its own events, as if scored alone."""
    instances = [f"checkout-api-{i:02d}" for i in range(1, 11)]
    raw, times = series(30, seed=5, spike_from=20)
    envelope = ("receivedAt", "agentId", "batchId")
    per_instance = {
        name: [{k: v for k, v in e.items() if k not in envelope} for e in events_of(raw, times, name)]
        for name in instances
    }
    alone = {name: [s.prediction for s in Scorer(model).score(ev)[0]] for name, ev in per_instance.items()}

    endpoint = HttpPredictor(model, validator, DetectionMetrics("m", "v1"), now)
    gate = threading.Barrier(len(instances))
    answers: dict[str, list] = {name: [] for name in instances}

    def client(name: str) -> None:
        for i in range(0, 30, 3):  # 10 requests of 3 events, in order, for this instance
            if i == 0:
                gate.wait()
            status, answer = endpoint(body(per_instance[name][i : i + 3]))
            assert status == 200
            answers[name] += [p["prediction"] for p in answer["predictions"]]

    threads = [threading.Thread(target=client, args=(name,)) for name in instances]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert answers == alone, "every request gets its own predictions, in its instance's order"
    assert endpoint.batches < 100, f"{endpoint.batches} predict_proba calls for 100 concurrent requests"


def test_a_failing_batch_fails_its_requests_and_the_scorer_goes_on(model, validator, event, monkeypatch):
    endpoint = HttpPredictor(model, validator, DetectionMetrics("m", "v1"), now)
    calls = {"n": 0}
    original = endpoint.scorer.score

    def flaky(events):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("model exploded")
        return original(events)

    monkeypatch.setattr(endpoint.scorer, "score", flaky)
    with pytest.raises(RuntimeError, match="exploded"):
        endpoint(body([event]))
    assert endpoint(body([event]))[0] == 200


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
    code, answer = handle_predict(raw, validator, fixed(), now)
    assert code == status
    assert answer["status"] == status
    assert detail in answer["detail"]


def test_limits_of_the_contract(validator, event):
    assert handle_predict(body([event] * 100), validator, fixed(), now)[0] == 200
    assert handle_predict(body([event] * 101), validator, fixed(), now)[0] == 400
    broken = json.loads(json.dumps(event))
    broken["metrics"]["cpuUsagePercent"] = 150
    status, answer = handle_predict(body([broken]), validator, fixed(), now)
    assert status == 400
    assert "/events/0/metrics/cpuUsagePercent" in answer["detail"]


@pytest.fixture
def api(model, validator):
    metrics = DetectionMetrics(model.version, model.feature_set_version)
    predictor = HttpPredictor(model, validator, metrics, now)
    app = create_app(LoopHealth(), metrics.registry, predictor.submit, model.info, predictor.observe)
    server = HttpApi("127.0.0.1", 0, app).start()
    yield server, metrics
    server.stop()


def _chunked_post(port: int, payload: bytes, chunk: int = 1000, *, end: bool = True) -> tuple[int, bytes]:
    """POST with Transfer-Encoding: chunked, as Java's HttpClient sends a streamed body (found in week 7).

    end=False leaves the body unfinished: no last chunk is sent."""
    with socket.create_connection(("127.0.0.1", port), timeout=30) as s:
        head = (
            "POST /v1/predict HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
            "Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        )
        s.sendall(head.encode())
        for i in range(0, len(payload), chunk):
            part = payload[i : i + chunk]
            s.sendall(f"{len(part):x}\r\n".encode() + part + b"\r\n")
        if end:
            s.sendall(b"0\r\n\r\n")
        answer = b""
        while data := s.recv(65536):
            answer += data
    status = int(answer.split(b" ", 2)[1])
    return status, answer.split(b"\r\n\r\n", 1)[1]


def test_chunked_request_bodies_are_read(api, event):
    server, _ = api
    status, answer = _chunked_post(server.port, body([event] * 3), chunk=700)
    assert status == 200
    assert len(json.loads(answer)["predictions"]) == 3
    # Too large: the server answers 413 at the first byte over the limit and closes without waiting for the
    # end. So nothing is sent after that byte: bytes still unread when the server closes reset the
    # connection, and the client sees the reset instead of the end of the answer (seen in CI, Dec 2026).
    status, _ = _chunked_post(server.port, b"x" * (256 * 1024 + 10), chunk=64 * 1024, end=False)
    assert status == 413


def test_one_connection_serves_several_requests(api, event):
    """Keep-alive (HTTP/1.1): B0 reuses connections; an HTTP/1.0 server closed them (week 7 finding)."""
    server, _ = api
    conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
    for _ in range(3):
        conn.request("POST", "/v1/predict", body=body([event]), headers={"Content-Type": "application/json"})
        answer = conn.getresponse()
        assert answer.status == 200 and answer.version == 11
        answer.read()
    sock = conn.sock
    assert sock is not None, "the server kept the connection open"
    conn.request("GET", "/health/live")
    assert conn.getresponse().status in (200, 503)
    assert conn.sock is sock, "same socket for every request"
    conn.close()


def request(port: int, method: str, path: str, payload: bytes | None = None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    conn.request(method, path, body=payload, headers={"Content-Type": "application/json"})
    r = conn.getresponse()
    out = r.status, r.getheader("Content-Type"), r.read()
    conn.close()
    return out


def test_over_http_with_latency_metric(api, event):
    server, metrics = api
    status, kind, answer = request(server.port, "POST", "/v1/predict", body([event]))
    assert (status, kind) == (200, "application/json")
    assert json.loads(answer)["predictions"][0]["eventId"] == event["eventId"]
    status, kind, _ = request(server.port, "POST", "/v1/predict", b"{")
    assert (status, kind) == (400, "application/problem+json")
    status, kind, answer = request(server.port, "POST", "/v1/other", b"{}")
    assert (status, kind) == (404, "application/problem+json") and json.loads(answer)["status"] == 404
    count = metrics.registry.get_sample_value(
        "detection_predict_duration_seconds_count", {"service": "detection-service", "status": "200"}
    )
    assert count == 1.0


def test_model_endpoint_describes_the_verified_model(api, model):
    server, _ = api
    status, kind, answer = request(server.port, "GET", "/v1/model")
    assert (status, kind) == (200, "application/json")
    info = json.loads(answer)
    assert info == model.info()
    assert info["version"] == "1.0.0-rc.1"
    assert info["files"]["pipeline.joblib"] == model.files["pipeline.joblib"]
