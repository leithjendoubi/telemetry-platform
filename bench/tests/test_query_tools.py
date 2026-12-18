"""Unit tests of the query-workload tools (week 14: LQ, BM-13, BM-14, FR-ANA-07 EXPLAIN evidence).

simulator\\.venv\\Scripts\\python -m pytest -q bench\\tests
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import latency_report
import run_queries

AT = datetime(2026, 12, 14, 12, tzinfo=UTC)


def test_query_list_covers_q1_to_q7_with_the_spec_windows() -> None:
    lines = run_queries.query_paths(AT, ["a-api", "b-api"], ["a-api-01"])
    assert len(lines) == 7 * run_queries.VARIANTS
    first = dict(lines[:7])
    assert list(first) == list(run_queries.QUERIES)
    assert first["Q1"] == "/api/v1/analytics/services"
    assert "from=2026-12-14T11:00:00Z&to=2026-12-14T12:00:00Z" in first["Q2"]  # 1 h
    assert "from=2026-12-13T12:00:00Z" in first["Q3"] and "maxPoints=300" in first["Q3"]  # 24 h at 5 min
    assert "/instances/a-api-01/" in first["Q4"] and "from=2026-12-14T06:00:00Z" in first["Q4"]  # 6 h raw
    assert "from=2026-12-07T12:00:00Z" in first["Q5"] and "bucket=1h" in first["Q5"]  # 7 days per hour
    assert "window=24h" in first["Q6"] and "n=10" in first["Q6"]
    assert "from=2026-11-14T12:00:00Z" in first["Q7"]  # 30 days
    assert "/services/b-api/" in dict(lines[7:14])["Q2"], "the variants rotate over the services"


def test_bm14_is_a_geometric_mean_and_no_query_may_be_slower() -> None:
    def run(name: str, p95: list[float]) -> dict:
        per = {q: {"latency_ms": {"p95": v}} for q, v in zip(run_queries.QUERIES, p95, strict=True)}
        return {"run_id": name, "per_query": per}

    b1 = run("b1", [100.0] * 7)
    result = run_queries.compare(b1, run("opt", [25.0] * 7))
    assert result["geometric_mean_reduction"] == pytest.approx(0.75)
    assert result["bm14_met"] and result["bm14_stretch_met"]
    # ratios 0.1 and 10: geometric mean 1 -> no reduction, and Q7 got slower
    mixed = run_queries.compare(b1, run("opt", [10.0, 100, 100, 100, 100, 100, 1000]))
    assert mixed["geometric_mean_reduction"] == pytest.approx(0.0, abs=1e-12)
    assert mixed["slower_queries"] == ["Q7"] and not mixed["bm14_met"]


def test_plans_are_read_out_of_the_postgres_log() -> None:
    log = (
        "2026-12-18 12:00:00.000 UTC [42] LOG:  checkpoint starting: time\n"
        "2026-12-18 12:00:01.000 UTC [43] LOG:  duration: 1.234 ms  plan:\n"
        "\t{\n"
        '\t  "Query Text": "SELECT bucket FROM cagg_service_1m WHERE service_name = $1",\n'
        '\t  "Plan": {"Node Type": "Append", "Actual Total Time": 1.1}\n'
        "\t}\n"
        "2026-12-18 12:00:01.500 UTC [44] LOG:  duration: 0.010 ms  plan:\n"
        "\t{\n"
        '\t  "Query Text": "SELECT 1",\n'
        '\t  "Plan": {"Node Type": "Result"}\n'
        "\t}\n"
    )
    plans = run_queries.plans_in(log)
    assert [p["Plan"]["Node Type"] for p in plans] == ["Append", "Result"]
    assert [run_queries.wanted(p) for p in plans] == [True, False]  # health checks are not workload queries


def test_latency_report_filters_one_query(tmp_path: Path) -> None:
    jtl = tmp_path / "r.jtl"
    jtl.write_text(
        "timeStamp,elapsed,label,responseCode,responseMessage,threadName,success\n"
        "1000,10,Q1,200,OK,t,true\n1000,500,Q7,200,OK,t,true\n2000,30,Q1,200,OK,t,true\n",
        encoding="utf-8",
    )
    q1 = latency_report.report(jtl, 0, "Q1")
    assert q1.ok == 2 and q1.latency_ms["max"] == 30.0
    assert latency_report.report(jtl, 0).ok == 3
