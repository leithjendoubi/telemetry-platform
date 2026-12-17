"""Acceptance tests AT-05, AT-06 and AT-07 of spec 13.6 against the running compose stack (week 12).

  AT-05  a slow downstream (S6) injected live by the simulator: the detection episode opens before the failure
         time of the ground truth, and the alert is stored within 5 s of detection publishing the episode
  AT-06  an operator marks an alert as a false positive: state, timeline, alert.state-changed.v1 and
         feedback.label.v1 show it (the UI arrives in week 16)
  AT-07  an operator suppresses a service: its new alerts are stored SUPPRESSED and not notified; after the
         rule's expiry, new alerts are OPEN and notified again

AT-05 needs a simulator run with --inject (smoke_test.py does it). AT-06 and AT-07 send contract-valid episode
records to anomaly.episode.v1 themselves, so they do not depend on what the model detects. Notifications go to
WebhookSink, a small HTTP receiver on this machine; compose passes its URL to the alerting service
(ALERTING_WEBHOOK_URL, through host.docker.internal).
"""

from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ALERTING = "http://localhost:8086"
KAFKA_BOOTSTRAP = "localhost:9092"
EPISODE_EXAMPLE = ROOT / "libs/telemetry-contracts/examples/anomaly-episode.json"
SINK_PORT = 18086


@dataclass
class Check:
    name: str
    expected: object
    actual: object

    @property
    def ok(self) -> bool:
        return self.expected == self.actual


class WebhookSink:
    """Receives the alerting service's webhook calls (FR-ALR-06) and keeps their bodies."""

    def __init__(self, port: int = SINK_PORT):
        bodies: list[dict] = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                try:
                    bodies.append(json.loads(raw))
                except ValueError:
                    bodies.append({"text": raw.decode("utf-8", "replace")})
                self.send_response(204)
                self.end_headers()

            def log_message(self, *args):  # quiet
                pass

        # Docker Desktop (Windows, macOS) reaches the host's loopback through host.docker.internal; on Linux
        # the containers come from the bridge network, so the receiver listens on every interface there.
        host = "0.0.0.0" if sys.platform.startswith("linux") else "127.0.0.1"  # noqa: S104 - Linux CI only
        self.bodies = bodies
        self.server = ThreadingHTTPServer((host, port), Handler)
        self.container_url = f"http://host.docker.internal:{port}/hook"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> WebhookSink:
        self.thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self.server.shutdown()
        self.server.server_close()

    def mentions(self, alert_id: str) -> bool:
        return any(alert_id in b.get("text", "") for b in self.bodies)


# ---------------------------------------------------------------- HTTP and Kafka helpers


def call(method: str, path: str, body: dict | None = None, actor: str = "smoke.operator") -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(  # noqa: S310 - fixed localhost URL
        ALERTING + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "X-Actor": actor},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as err:
        raw = err.read()
        return err.code, json.loads(raw) if raw else {}


def alerts(query: str = "") -> list[dict]:
    return call("GET", "/api/v1/alerts?limit=200" + query)[1]["items"]


def wait_for[T](find: Callable[[], T | None], timeout: float) -> T | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = find()
        if found is not None:
            return found
        time.sleep(0.2)
    return None


def alert_of_episode(episode_id: str, timeout: float = 10) -> dict | None:
    return wait_for(lambda: next((a for a in alerts() if a["episodeId"] == episode_id), None), timeout)


def iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class Kafka:
    def __init__(self):
        from confluent_kafka import Producer  # bench/requirements.txt

        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})

    def episode(self, service: str, instance: str, peak: float = 0.8) -> str:
        """Publishes an OPENED record (anomaly-episode.1.0.json) and returns its episodeId."""
        record = json.loads(EPISODE_EXAMPLE.read_text(encoding="utf-8"))
        now = datetime.now(UTC)
        episode_id = str(uuid.uuid4())
        record.update(
            episodeId=episode_id,
            type="OPENED",
            openedAt=iso(now - timedelta(seconds=30)),
            closedAt=None,
            peakProbability=peak,
            triggerEventId=str(uuid.uuid4()),
            eventTime=iso(now - timedelta(seconds=30)),
            detectedAt=iso(now),
        )
        record["subject"].update(serviceName=service, instanceId=instance)
        self.producer.produce("anomaly.episode.v1", key=instance, value=json.dumps(record).encode())
        if self.producer.flush(10) != 0:
            raise RuntimeError("episode record not delivered to Kafka")
        return episode_id

    @staticmethod
    def read(topic: str, match: Callable[[str, dict], bool], want: int, timeout: float = 15) -> list[dict]:
        """Records of the topic (from the beginning) whose key and value match; waits for `want` of them."""
        from confluent_kafka import Consumer

        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": f"smoke-{uuid.uuid4()}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe([topic])
        found: list[dict] = []
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline and len(found) < want:
                msg = consumer.poll(0.5)
                if msg is None or msg.error():
                    continue
                raw_key, raw_value = msg.key(), msg.value()
                key = raw_key.decode() if isinstance(raw_key, bytes) else (raw_key or "")
                if raw_value is None:
                    continue
                value = json.loads(raw_value)
                if match(key, value):
                    found.append({"key": key, "value": value})
        finally:
            consumer.close()
        return found


# ---------------------------------------------------------------- the acceptance tests


def at05(incidents_file: Path, instance: str, sink: WebhookSink) -> list[Check]:
    checks: list[Check] = []
    incidents = [json.loads(line) for line in incidents_file.read_text(encoding="utf-8").splitlines() if line]
    injected = [i for i in incidents if i["scenario"] == "S6" and i["instances"][0]["instanceId"] == instance]
    checks.append(Check("AT-05 injected S6 in the ground truth", 1, len(injected)))
    if not injected:
        return checks
    truth = injected[0]["instances"][0]
    onset, failure = parse(truth["onset"]), parse(truth["failure"])
    alert = wait_for(
        lambda: next(
            (
                a
                for a in alerts(f"&service={injected[0]['serviceName']}")
                if a["instanceId"] == instance and parse(a["openedAt"]) >= onset - timedelta(minutes=2)
            ),
            None,
        ),
        30,
    )
    checks.append(Check("AT-05 alert raised for the injected instance", True, alert is not None))
    if alert is None:
        return checks
    lead = (failure - parse(alert["openedAt"])).total_seconds()
    checks.append(Check("AT-05 episode opened before t_failure", True, lead > 0))
    print(f"  AT-05 lead time {lead:.0f} s before the failure (episode opened {alert['openedAt']})")
    visible_after = (parse(alert["raisedAt"]) - parse(alert["detectedAt"])).total_seconds()
    checks.append(Check("AT-05 alert stored within 5 s of the episode", True, visible_after <= 5.0))
    print(f"  AT-05 alert stored {visible_after:.3f} s after detection published the episode")
    notified = wait_for(lambda: True if sink.mentions(alert["alertId"]) else None, 15)
    checks.append(Check("AT-05 webhook notified", True, notified is True))
    # the operator confirms it: a positive feedback label, state unchanged (spec 7.5)
    status, _ = call(
        "POST", f"/api/v1/alerts/{alert['alertId']}/override", {"type": "CONFIRMED", "reason": "injected S6"}
    )
    checks.append(Check("AT-05 confirm -> 200", 200, status))
    labels = Kafka.read("feedback.label.v1", lambda k, v: v["alertId"] == alert["alertId"], 1)
    checks.append(Check("AT-05 positive feedback label", [1], [x["value"]["label"] for x in labels]))
    return checks


def at06(kafka: Kafka) -> list[Check]:
    checks: list[Check] = []
    episode = kafka.episode("at06-api", "at06-api-01")
    alert = alert_of_episode(episode)
    checks.append(Check("AT-06 alert raised OPEN", "OPEN", alert and alert["state"]))
    if alert is None:
        return checks
    alert_id = alert["alertId"]
    status, body = call(
        "POST",
        f"/api/v1/alerts/{alert_id}/override",
        {"type": "FALSE_POSITIVE", "reason": "planned load test"},
        actor="jane.operator",
    )
    checks.append(Check("AT-06 override -> 200", 200, status))
    checks.append(Check("AT-06 state", "FALSE_POSITIVE", body.get("state")))
    last = (body.get("timeline") or [{}])[-1]
    checks.append(
        Check(
            "AT-06 timeline entry (type, actor, reason)",
            ("AlertMarkedFalsePositive", "jane.operator", "planned load test"),
            (last.get("eventType"), last.get("actor"), last.get("reason")),
        )
    )
    labels = Kafka.read("feedback.label.v1", lambda k, v: v["alertId"] == alert_id, 1)
    checks.append(
        Check(
            "AT-06 feedback.label.v1 (key, label, role)",
            [("at06-api-01", 0, "OPERATOR")],
            [(x["key"], x["value"]["label"], x["value"]["actorRole"]) for x in labels],
        )
    )
    changes = Kafka.read("alert.state-changed.v1", lambda k, v: k == alert_id, 2)
    checks.append(
        Check(
            "AT-06 alert.state-changed.v1 records",
            ["AlertRaised", "AlertMarkedFalsePositive"],
            [x["value"]["eventType"] for x in changes],
        )
    )
    again, _ = call("POST", f"/api/v1/alerts/{alert_id}/acknowledge")
    checks.append(Check("AT-06 command on a final alert -> 409", 409, again))
    return checks


def at07(kafka: Kafka, sql_alerting: Callable[[str], str], sink: WebhookSink) -> list[Check]:
    checks: list[Check] = []
    status, rule = call(
        "POST",
        "/api/v1/suppressions",
        {"scopeType": "SERVICE", "scopeValue": "at07-api", "ttlMinutes": 15, "reason": "deploy window"},
        actor="jane.operator",
    )
    checks.append(Check("AT-07 suppression created -> 201", 201, status))
    if status != 201:
        return checks
    episode = kafka.episode("at07-api", "at07-api-01")
    suppressed = alert_of_episode(episode)
    checks.append(
        Check("AT-07 new alert stored SUPPRESSED", "SUPPRESSED", suppressed and suppressed["state"])
    )
    time.sleep(3)  # time for a (wrong) notification to arrive
    if suppressed:
        checks.append(
            Check("AT-07 suppressed alert not notified", False, sink.mentions(suppressed["alertId"]))
        )
        checks.append(
            Check(
                "AT-07 no notification row",
                "0",
                sql_alerting(
                    # a UUID returned by our own API, checked by uuid.UUID: no outside input
                    f"SELECT count(*) FROM notification WHERE alert_id = '{uuid.UUID(suppressed['alertId'])}'"  # noqa: S608
                ),
            )
        )
    # the rule's time runs out: it was created an hour ago with a one-hour TTL (the API keeps the
    # 15-minute minimum); the id is a UUID returned by our own API, checked by uuid.UUID
    sql_alerting(
        "UPDATE suppression_rule SET created_at = now() - interval '1 hour', "  # noqa: S608
        f"expires_at = now() - interval '1 second' WHERE id = '{uuid.UUID(rule['ruleId'])}'"
    )
    active = [r["ruleId"] for r in call("GET", "/api/v1/suppressions?active=true")[1]]
    checks.append(Check("AT-07 rule no longer active after expiry", False, rule["ruleId"] in active))
    episode = kafka.episode("at07-api", "at07-api-02")
    after = alert_of_episode(episode)
    checks.append(Check("AT-07 alert after expiry is OPEN", "OPEN", after and after["state"]))
    if after:
        notified = wait_for(lambda: True if sink.mentions(after["alertId"]) else None, 15)
        checks.append(Check("AT-07 alert after expiry notified", True, notified is True))
    return checks


def run_all(
    incidents_file: Path, instance: str, sql_alerting: Callable[[str], str], sink: WebhookSink
) -> list[Check]:
    kafka = Kafka()
    return [*at05(incidents_file, instance, sink), *at06(kafka), *at07(kafka, sql_alerting, sink)]
