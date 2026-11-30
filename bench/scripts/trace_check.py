"""Checks W3C trace propagation through Kafka (week 5 step B2, ADR-0013).

Reads up to --limit records of telemetry.raw.v1 and all of telemetry.scored.v1 and compares, per eventId, the
traceparent headers: the scored record must carry the SAME trace ID as the raw record, with a DIFFERENT span
ID (the detection span). Used by smoke_test.py; also runs on its own (needs confluent-kafka, see
bench/requirements.txt):

    simulator\\.venv\\Scripts\\python bench\\scripts\\trace_check.py
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import dataclass

from confluent_kafka import Consumer


@dataclass
class TraceResult:
    raw_read: int
    matched: int  # raw records whose eventId is also in the scored topic
    with_headers: int  # ... of which both records carry a traceparent
    continued: int  # ... of which the scored record has the same trace ID and a new span ID
    example: tuple[str, str] | None

    @property
    def ok(self) -> bool:
        return self.matched > 0 and self.continued == self.matched


def _read(topic: str, limit: int, bootstrap: str) -> dict[str, str | None]:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"trace-check-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    out: dict[str, str | None] = {}
    empty_polls = 0
    while len(out) < limit and empty_polls < 6:
        batch = consumer.consume(num_messages=500, timeout=1.0)
        empty_polls = 0 if batch else empty_polls + 1
        for m in batch:
            value = m.value()
            if m.error() or value is None:
                continue
            tp = dict(m.headers() or []).get("traceparent")
            # first copy only: an agent may send an event twice (B5); both copies share a partition (same
            # key), so the first raw copy and the first scored copy are the same delivery
            out.setdefault(json.loads(value)["eventId"], tp.decode() if isinstance(tp, bytes) else tp)
    consumer.close()
    return out


def check(bootstrap: str = "localhost:9092", limit: int = 2000) -> TraceResult:
    raw = _read("telemetry.raw.v1", limit, bootstrap)
    scored = _read("telemetry.scored.v1", 10**9, bootstrap)
    pairs = [(raw[e], scored[e]) for e in raw if e in scored]
    both = [(r, s) for r, s in pairs if r and s]
    continued = [
        (r, s) for r, s in both if r.split("-")[1] == s.split("-")[1] and r.split("-")[2] != s.split("-")[2]
    ]
    return TraceResult(len(raw), len(pairs), len(both), len(continued), both[0] if both else None)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--limit", type=int, default=5000)
    args = parser.parse_args()
    r = check(args.bootstrap, args.limit)
    print(f"raw records read: {r.raw_read}, matched in scored: {r.matched}")
    print(f"pairs with traceparent on both: {r.with_headers}, same trace + new span: {r.continued}")
    if r.example:
        print(f"example  raw   : {r.example[0]}\n         scored: {r.example[1]}")
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
