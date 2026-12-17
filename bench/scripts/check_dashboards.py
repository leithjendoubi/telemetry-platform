"""Checks the provisioned Grafana dashboards and the trace store with live data (week 5 steps B3, B4).

Through Grafana's HTTP API it checks that:
  - both data sources (Prometheus, Tempo) are healthy,
  - the dashboards "Platform health" and "Pipeline" are provisioned,
  - every query of every panel returns data (except the few listed in MAY_BE_EMPTY, e.g. the 5xx ratio,
    which is empty when there were no errors),
and through Tempo's API that an event's trace holds gateway and detection spans and that an analytics batch
span links to it.

Run after traffic went through the stack with the obs profile (smoke_test.py --obs does this):

    simulator\\.venv\\Scripts\\python bench\\scripts\\check_dashboards.py
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

DASHBOARDS = ("platform-health", "pipeline", "alerting")
# panel titles whose queries may legitimately return nothing in a clean run
MAY_BE_EMPTY = {"HTTP 5xx ratio"}


@dataclass
class Result:
    name: str
    ok: bool
    detail: str = ""


class Api:
    def __init__(self, base: str, user: str | None = None, password: str | None = None) -> None:
        if not base.startswith("http://localhost:"):
            raise ValueError(f"unexpected URL {base}")
        self.base = base
        self.auth = (
            "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode() if user is not None else None
        )

    def call(self, path: str, body: dict | None = None) -> dict:
        request = urllib.request.Request(  # noqa: S310 - base URL checked in __init__
            self.base + path,
            data=json.dumps(body).encode() if body is not None else None,
            headers={
                "Content-Type": "application/json",
                **({"Authorization": self.auth} if self.auth else {}),
            },
        )
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            return json.loads(response.read())


def _has_values(answer: dict, ref: str) -> bool:
    frames = answer.get("results", {}).get(ref, {}).get("frames", [])
    for frame in frames:
        values = frame.get("data", {}).get("values") or []
        if values and values[-1]:  # last column holds the numbers
            return True
    return False


def check_grafana(grafana: Api) -> list[Result]:
    results = []
    for uid in ("prometheus", "tempo"):
        try:
            health = grafana.call(f"/api/datasources/uid/{uid}/health")
            results.append(
                Result(f"grafana datasource {uid}", health.get("status") == "OK", health.get("message", ""))
            )
        except urllib.error.HTTPError as err:
            results.append(Result(f"grafana datasource {uid}", False, f"HTTP {err.code}"))
    for uid in DASHBOARDS:
        try:
            board = grafana.call(f"/api/dashboards/uid/{uid}")["dashboard"]
        except urllib.error.HTTPError as err:
            results.append(Result(f"dashboard {uid} provisioned", False, f"HTTP {err.code}"))
            continue
        results.append(Result(f"dashboard {uid} provisioned", True, board["title"]))
        for panel in board["panels"]:
            queries = [
                {
                    "refId": t["refId"],
                    "datasource": {"uid": "prometheus"},
                    "expr": t["expr"],
                    "intervalMs": 5000,
                    "maxDataPoints": 200,
                }
                for t in panel["targets"]
            ]
            answer = grafana.call("/api/ds/query", {"queries": queries, "from": "now-15m", "to": "now"})
            filled = [q["refId"] for q in queries if _has_values(answer, q["refId"])]
            ok = panel["title"] in MAY_BE_EMPTY or len(filled) == len(queries)
            results.append(
                Result(f"{uid}: {panel['title']}", ok, f"{len(filled)}/{len(queries)} queries with data")
            )
    return results


def _services(trace: dict) -> set[str]:
    return {
        attr["value"]["stringValue"]
        for batch in trace.get("batches", [])
        for attr in batch.get("resource", {}).get("attributes", [])
        if attr["key"] == "service.name"
    }


def _spans(trace: dict) -> list[dict]:
    return [
        span
        for batch in trace.get("batches", [])
        for scope in batch.get("scopeSpans", [])
        for span in scope["spans"]
    ]


def check_tempo(tempo: Api) -> Result:
    """Follows one event: gateway and detection spans share a trace, and an analytics batch span links to it.

    The analytics writer consumes in batches; by OpenTelemetry's messaging conventions a batch gets its own
    span with one LINK per record's trace, not a child span in every trace (ADR-0013).
    """
    name = "tempo: gateway -> detection trace, linked from analytics batch"
    query = urllib.parse.quote('{resource.service.name="analytics-service" && kind=consumer}')
    batches = tempo.call(f"/api/search?q={query}&limit=5").get("traces", [])
    for found in batches:
        links = [
            link
            for span in _spans(tempo.call(f"/api/traces/{found['traceID']}"))
            for link in span.get("links", [])
        ]
        for link in links[:20]:
            linked_id = base64.b64decode(link["traceId"]).hex()
            if {"ingestion-gateway", "detection-service"} <= _services(
                tempo.call(f"/api/traces/{linked_id}")
            ):
                return Result(name, True, f"batch {found['traceID']} -> trace {linked_id}")
    return Result(name, False, f"{len(batches)} analytics batch traces checked")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--grafana", default=f"http://localhost:{os.environ.get('GRAFANA_PORT', '3001')}")
    parser.add_argument("--tempo", default=f"http://localhost:{os.environ.get('TEMPO_PORT', '3200')}")
    parser.add_argument("--user", default="admin")
    parser.add_argument("--password", default=os.environ.get("GRAFANA_ADMIN_PASSWORD", "grafana_dev_only"))
    args = parser.parse_args()
    results = [*check_grafana(Api(args.grafana, args.user, args.password)), check_tempo(Api(args.tempo))]
    for r in results:
        print(f"{'PASS' if r.ok else 'FAIL'}  {r.name}  ({r.detail})")
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
