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
    fields = [line.split("\t") for line in lines]
    assert [int(n) for _, _, n in fields] == list(range(400)), "third column = line number (JMeter logs it)"
    return [(key, json.loads(body)) for key, body, _ in fields]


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
    batches = [json.loads(line.split("\t")[1]) for line in out.read_text(encoding="utf-8").splitlines()]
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

    def line(n: int, ts: str) -> str:
        return f"k\t{json.dumps({'events': [{'eventId': f'e{n}', 'timestamp': ts}]})}\t{n}"

    corpus = tmp_path / "c.tsv"
    stamps = ["2026-12-01T10:00:00.400Z", "2026-12-01T10:00:00.100Z", "2026-12-01T10:00:10.900Z",
              "2026-12-01T10:00:10.300Z", "2026-12-01T10:00:20.000Z"]  # fmt: skip
    corpus.write_text("\n".join(line(n, s) for n, s in enumerate(stamps)) + "\n", encoding="utf-8")
    first, last, ids = run_load.events_of(corpus, [0, 1, 2, 3])  # JMeter sent only 4 lines
    assert (first, last, len(ids)) == ("2026-12-01T10:00:00.100Z", "2026-12-01T10:00:10.900Z", 4)


# ------------------------------------------------------------------ BM-08 histogram quantiles
METRICS_TEXT = """# HELP detection_inference_latency_seconds x
detection_inference_latency_seconds_bucket{le="0.01",service="detection-service"} 10.0
detection_inference_latency_seconds_bucket{le="0.05",service="detection-service"} 90.0
detection_inference_latency_seconds_bucket{le="0.1",service="detection-service"} 99.0
detection_inference_latency_seconds_bucket{le="+Inf",service="detection-service"} 100.0
detection_predict_duration_seconds_bucket{le="0.01",service="detection-service",status="200"} 4.0
detection_predict_duration_seconds_bucket{le="+Inf",service="detection-service",status="200"} 4.0
detection_predict_duration_seconds_bucket{le="0.01",service="detection-service",status="400"} 1.0
"""


def test_histogram_quantiles_interpolate_inside_the_bucket():
    import bm08

    cumulative = bm08.buckets(METRICS_TEXT, "detection_inference_latency_seconds")
    assert cumulative[0] == (0.01, 10.0) and cumulative[-1][1] == 100.0
    assert bm08.quantile(cumulative, 0.5) == pytest.approx(0.01 + 0.04 * 40 / 80)
    assert bm08.quantile(cumulative, 0.99) == pytest.approx(0.1)
    assert bm08.quantile(cumulative, 1.0) == pytest.approx(0.1)  # +Inf bucket: the last finite bound
    assert bm08.quantile([], 0.5) is None
    assert bm08.summary_of(cumulative)["p95"] == pytest.approx(50 + 50 * 5 / 9, abs=0.01)


def test_histogram_delta_and_status_filter():
    import bm08

    after = bm08.buckets(METRICS_TEXT, "detection_predict_duration_seconds", "200")
    assert after == [(0.01, 4.0), (float("inf"), 4.0)]
    before = [(0.01, 1.0), (float("inf"), 1.0)]
    assert bm08.delta(after, before) == [(0.01, 3.0), (float("inf"), 3.0)]
    assert bm08.verdict({"p95": 90.0, "p99": 150.0}) == {"must": True, "stretch": False}
    assert bm08.verdict({"p95": None, "p99": None}) == {"must": False, "stretch": False}
    # fast in-service latency does not pass when the rate of BM-08 was not reached (week 11, /v1/predict)
    assert bm08.verdict({"p95": 50.0, "p99": 75.0}, held=False) == {"must": False, "stretch": False}
    assert not bm08.load_held(250, 108.4, 0.0)
    assert not bm08.load_held(250, 250.0, 0.002)
    assert bm08.load_held(250, 249.0, 0.0)


def test_predict_corpus_drops_the_ingest_envelope(tmp_path):
    import bm08

    batch = {"batchId": "b", "agentId": "a", "events": [{"eventId": "e1"}]}
    (tmp_path / "in.tsv").write_text(f"key-1\t{json.dumps(batch)}\t7\n", encoding="utf-8")
    assert bm08.predict_corpus(tmp_path / "in.tsv", tmp_path / "out.tsv") == 1
    key, body, number = (tmp_path / "out.tsv").read_text(encoding="utf-8").rstrip("\n").split("\t")
    assert key == "key-1" and json.loads(body) == {"events": [{"eventId": "e1"}]} and number == "7"


def test_accounting_uses_the_lines_jmeter_reports_as_sent(tmp_path):
    """BM-06 by id (week 11): when a run ends, some threads have read a line they never send while others
    already sent later lines, so the lines come from JMeter's results, not from the first N lines; repeated
    ids count once."""

    def line(n: int, *ids: str) -> str:
        events = [{"eventId": i, "timestamp": "2026-12-01T10:00:00Z"} for i in ids]
        return f"k\t{json.dumps({'events': events})}\t{n}"

    corpus = tmp_path / "c.tsv"
    corpus.write_text("\n".join([line(0, "a", "b"), line(1, "b", "c"), line(2, "d"), line(3, "e")]) + "\n")
    results = tmp_path / "results.jtl"
    results.write_text(
        "timeStamp,elapsed,responseCode,line\n1,5,202,0\n2,5,202,3\n3,5,503,1\n", encoding="utf-8"
    )
    sent = run_load.sent_lines(results)
    assert sent == {0: "202", 3: "202", 1: "503"}
    assert run_load.events_of(corpus, sent)[2] == ["a", "b", "c", "e"]  # line 2 was read, never sent
    assert run_load.events_of(corpus, [n for n, c in sent.items() if c == "202"])[2] == ["a", "b", "e"]
