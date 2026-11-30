"""Acceptance tests AT-02, AT-03 and AT-04 of spec 15 against the running compose stack (week 5, step C).

  AT-02  batch with valid and invalid events: valid ones stored, invalid ones listed with codes in the
         202 body and published to telemetry.rejected.v1
  AT-03  missing, wrong and revoked API keys (and an agent-ID mismatch): 401 or 403, nothing published
  AT-04  an agent exceeds its quota: 429 with Retry-After; another agent is unaffected

The script adds its own test agents to ingestion_db (prefix 'agent-at0'): one revoked, two with a quota
of 1 request/s and a burst of 2, so AT-04 does not depend on how fast this machine can send. smoke_test.py
runs it after its reconciliation; on its own (stack running):

    simulator\\.venv\\Scripts\\python bench\\scripts\\acceptance.py
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

GATEWAY = "http://localhost:8081/api/v1/telemetry/ingest"
SERVICE = "checkout-api"
VALID_KEY = "dev-agent-checkout-api"  # public dev key of the simulator agent (dev seed)
TEST_AGENTS = {  # agent id -> (key, status, rate_limit_rps, burst)
    "agent-at03-revoked": ("at03-revoked-key", "REVOKED", 50, 100),
    "agent-at04-greedy": ("at04-greedy-key", "ACTIVE", 1, 2),
    "agent-at04-neighbour": ("at04-neighbour-key", "ACTIVE", 1, 2),
}


@dataclass
class Check:
    name: str
    expected: object
    actual: object

    @property
    def ok(self) -> bool:
        return self.expected == self.actual


@dataclass
class Answer:
    status: int
    body: dict
    retry_after: str | None


def event(cpu: float = 42.0, memory_used: int = 1_000_000) -> dict:
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return {
        "eventId": str(uuid.uuid4()),
        "timestamp": now,
        "intervalSeconds": 15,
        "resource": {
            "serviceName": SERVICE,
            "instanceId": f"{SERVICE}-01",
            "environment": "prod",
            "region": "eu-south-1",
        },
        "metrics": {
            "cpuUsagePercent": cpu,
            "memoryUsedBytes": memory_used,
            "memoryLimitBytes": 2_000_000,
            "networkRxBytesPerSec": 1.0,
            "networkTxBytesPerSec": 1.0,
            "diskReadBytesPerSec": 1.0,
            "diskWriteBytesPerSec": 1.0,
            "activeThreadCount": 10,
            "httpRequestsPerSec": 5.0,
            "httpErrorRatePercent": 0.0,
            "httpLatencyP95Ms": 20.0,
            "gcPauseMsPerMin": 1.0,
        },
    }


def batch(agent_id: str, events: list[dict]) -> dict:
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return {
        "schemaVersion": "1.0",
        "batchId": str(uuid.uuid4()),
        "agent": {"agentId": agent_id, "agentVersion": "acceptance", "sentAt": now},
        "events": events,
    }


def post(body: dict, key: str | None) -> Answer:
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["X-API-Key"] = key
    request = urllib.request.Request(GATEWAY, data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=10) as r:  # noqa: S310 - fixed localhost URL
            return Answer(r.status, json.loads(r.read() or b"{}"), r.headers.get("Retry-After"))
    except urllib.error.HTTPError as e:
        raw = e.read()
        return Answer(e.code, json.loads(raw) if raw else {}, e.headers.get("Retry-After"))


def add_test_agents(sql_ingestion: Callable[[str], str]) -> None:
    rows = ", ".join(
        f"('{agent}', 'acceptance test agent', '{hashlib.sha256(key.encode()).hexdigest()}', "
        f"ARRAY['{SERVICE}'], {rps}, {burst}, '{status}')"
        for agent, (key, status, rps, burst) in TEST_AGENTS.items()
    )
    columns = "agent_id, display_name, api_key_hash, allowed_services, rate_limit_rps, burst, status"
    # every value comes from TEST_AGENTS in this file, none from outside
    sql_ingestion(f"INSERT INTO agent ({columns}) VALUES {rows} ON CONFLICT (agent_id) DO NOTHING")  # noqa: S608


def wait_for_rows(sql_analytics: Callable[[str], str], event_ids: list[str], timeout_s: float = 60) -> int:
    ids = ", ".join(f"'{e}'" for e in event_ids)  # UUIDs made by this script
    deadline = time.monotonic() + timeout_s
    found = 0
    while time.monotonic() < deadline:
        found = int(sql_analytics(f"SELECT count(*) FROM telemetry_event WHERE event_id IN ({ids})"))  # noqa: S608
        if found == len(event_ids):
            break
        time.sleep(1)
    return found


def at02(sql_analytics: Callable[[str], str], topic_records: Callable[[str], int]) -> list[Check]:
    rejected_before, raw_before = topic_records("telemetry.rejected.v1"), topic_records("telemetry.raw.v1")
    valid = [event(), event()]
    invalid = [event(cpu=150.0), event(memory_used=3_000_000)]  # schema limit 100 %; memory used > limit
    answer = post(batch("agent-checkout-api", [valid[0], invalid[0], valid[1], invalid[1]]), VALID_KEY)
    codes = sorted(r["code"] for r in answer.body.get("rejections", []))
    rejected_ids = sorted(r["eventId"] for r in answer.body.get("rejections", []))
    return [
        Check("AT-02 status", 202, answer.status),
        Check("AT-02 body accepted", 2, answer.body.get("accepted")),
        Check("AT-02 body rejected", 2, answer.body.get("rejected")),
        Check("AT-02 body codes", ["SCHEMA_VIOLATION", "SEMANTIC_VIOLATION"], codes),
        Check("AT-02 body rejected eventIds", sorted(e["eventId"] for e in invalid), rejected_ids),
        Check("AT-02 telemetry.rejected.v1 +2", rejected_before + 2, topic_records("telemetry.rejected.v1")),
        Check("AT-02 telemetry.raw.v1 +2", raw_before + 2, topic_records("telemetry.raw.v1")),
        Check("AT-02 valid events stored", 2, wait_for_rows(sql_analytics, [e["eventId"] for e in valid])),
    ]


def at03(topic_records: Callable[[str], int]) -> list[Check]:
    before = topic_records("telemetry.raw.v1"), topic_records("telemetry.rejected.v1")
    one_invalid = [event(), event(cpu=150.0)]  # would publish to both topics if it got through
    checks = [
        Check("AT-03 missing key", 401, post(batch("agent-checkout-api", one_invalid), None).status),
        Check("AT-03 wrong key", 401, post(batch("agent-checkout-api", one_invalid), "not-a-key").status),
        Check(
            "AT-03 revoked key",
            403,
            post(batch("agent-at03-revoked", one_invalid), "at03-revoked-key").status,
        ),
        Check(
            "AT-03 key of another agent",
            403,
            post(batch("agent-at04-neighbour", one_invalid), VALID_KEY).status,
        ),
    ]
    after = topic_records("telemetry.raw.v1"), topic_records("telemetry.rejected.v1")
    return [*checks, Check("AT-03 nothing published (raw, rejected)", before, after)]


def at04() -> list[Check]:
    greedy = [post(batch("agent-at04-greedy", [event()]), "at04-greedy-key") for _ in range(5)]
    statuses = [a.status for a in greedy]
    limited = [a for a in greedy if a.status == 429]
    neighbour = [
        post(batch("agent-at04-neighbour", [event()]), "at04-neighbour-key").status for _ in range(2)
    ]
    return [
        Check("AT-04 greedy agent: first requests within burst", [202, 202], statuses[:2]),
        Check("AT-04 greedy agent: then 429", True, len(limited) >= 2),
        Check("AT-04 429 has Retry-After >= 1 s", True, all(int(a.retry_after or 0) >= 1 for a in limited)),
        Check("AT-04 neighbour agent unaffected", [202, 202], neighbour),
    ]


def run_all(
    sql_ingestion: Callable[[str], str],
    sql_analytics: Callable[[str], str],
    topic_records: Callable[[str], int],
) -> list[Check]:
    add_test_agents(sql_ingestion)
    return [*at02(sql_analytics, topic_records), *at03(topic_records), *at04()]


def main() -> int:
    from smoke_test import sql_in, topic_records

    checks = run_all(lambda q: sql_in("ingestion_db", q), lambda q: sql_in("analytics_db", q), topic_records)
    for c in checks:
        print(f"{'PASS' if c.ok else 'FAIL'}  {c.name}: expected {c.expected}, actual {c.actual}")
    return 0 if all(c.ok for c in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
