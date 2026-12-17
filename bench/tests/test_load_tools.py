"""Unit tests of the load-test tools (spec 13.1): latency report, request corpus, accounting window.

simulator\\.venv\\Scripts\\python -m pytest -q bench\\tests
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import latency_report
import make_corpus
import run_load

HEADER = "timeStamp,elapsed,label,responseCode,responseMessage,threadName,success\n"


def write_jtl(path: Path, rows: list[tuple[int, int, str]]) -> Path:
    path.write_text(
        HEADER + "".join(f"{t},{e},ingest,{c},x,t-1,{str(c.startswith('2')).lower()}\n" for t, e, c in rows),
        encoding="utf-8",
    )
    return path


def test_percentiles_come_from_the_raw_samples_after_the_warmup(tmp_path):
    # 10 s of warm-up with slow answers (1,000 ms) that must not count, then 100 samples of 1..100 ms
    warm = [(1_000_000 + i * 100, 1000, "202") for i in range(100)]
    steady = [(1_010_000 + i * 100, i + 1, "202") for i in range(100)]
    r = latency_report.report(write_jtl(tmp_path / "r.jtl", warm + steady), warmup_s=10)
    assert r.samples_total == 200
    assert r.samples_measured == 100
    assert r.latency_ms["p50"] == pytest.approx(50.5)
    assert r.latency_ms["p99"] == pytest.approx(99.01)
    assert r.latency_ms["max"] == 100
    assert r.passes(p95_ms=96, p99_ms=100)
    assert not r.passes(p95_ms=90)


def test_server_errors_count_but_client_refusals_do_not(tmp_path):
    rows = [(1_000_000 + i, 5, "202") for i in range(996)]
    rows += [(1_001_000, 5, "429"), (1_001_001, 5, "401"), (1_001_002, 5, "503"), (1_001_003, 5, "500")]
    r = latency_report.report(write_jtl(tmp_path / "r.jtl", rows), warmup_s=0)
    assert r.status_counts == {"202": 996, "401": 1, "429": 1, "500": 1, "503": 1}
    assert r.error_5xx_ratio == pytest.approx(2 / 1000)  # BM-03: 429 and 401 are intentional, not errors
    assert r.ok == 996
    assert not r.passes(max_5xx=0.001)
    assert r.passes(max_5xx=0.002)


def test_empty_results_never_pass(tmp_path):
    r = latency_report.report(write_jtl(tmp_path / "r.jtl", []), warmup_s=0)
    assert r.samples_total == 0
    assert not r.passes()


@pytest.fixture(scope="module")
def corpus(tmp_path_factory) -> list[tuple[str, dict]]:
    out = tmp_path_factory.mktemp("corpus") / "c.tsv"
    assert make_corpus.main(["--requests", "400", "--out", str(out)]) == 0
    lines = out.read_text(encoding="utf-8").splitlines()
    return [(key, json.loads(body)) for key, body in (line.split("\t", 1) for line in lines)]


def test_corpus_has_one_unique_event_per_request_and_matching_keys(corpus):
    assert len(corpus) == 400
    ids = [b["events"][0]["eventId"] for _, b in corpus]
    assert len(set(ids)) == 400, "BM-06 accounting needs unique eventIds"
    for key, batch in corpus:
        assert len(batch["events"]) == 1
        service = batch["agent"]["agentId"].removeprefix("agent-")
        assert key == f"dev-agent-{service}"
        assert batch["events"][0]["resource"]["serviceName"] == service


def test_batched_corpus_keeps_every_event_once_and_one_agent_per_request(tmp_path):
    out = tmp_path / "c.tsv"
    assert make_corpus.main(["--requests", "20", "--events-per-request", "50", "--out", str(out)]) == 0
    batches = [json.loads(line.split("\t", 1)[1]) for line in out.read_text(encoding="utf-8").splitlines()]
    events = [e for b in batches for e in b["events"]]
    assert len(batches) >= 20  # each request holds ONE agent's events, so a service's last batch may be short
    assert len(events) == 1000
    assert len({e["eventId"] for e in events}) == 1000
    for b in batches:
        assert len(b["events"]) <= 50
        assert {e["resource"]["serviceName"] for e in b["events"]} == {
            b["agent"]["agentId"].removeprefix("agent-")
        }


def test_accounting_window_spans_the_earliest_and_latest_event(tmp_path):
    """The corpus is in interval order, but sensor jitter makes the first line not the earliest event."""

    def line(ts: str) -> str:
        return "k\t" + json.dumps({"events": [{"timestamp": ts}]})

    corpus = tmp_path / "c.tsv"
    stamps = ["2026-12-01T10:00:00.400Z", "2026-12-01T10:00:00.100Z", "2026-12-01T10:00:10.900Z",
              "2026-12-01T10:00:10.300Z", "2026-12-01T10:00:20.000Z"]  # fmt: skip
    corpus.write_text("\n".join(line(s) for s in stamps) + "\n", encoding="utf-8")
    first, last, events = run_load.sent_window(corpus, requests=4)  # JMeter sent only 4 lines
    assert (first, last, events) == ("2026-12-01T10:00:00.100Z", "2026-12-01T10:00:10.900Z", 4)
