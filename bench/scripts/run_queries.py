"""Query workload LQ (spec 4.2, 13.2: Q1-Q7, BM-13, BM-14) against the optimised analytics service or
baseline B1, and the EXPLAIN (ANALYZE, BUFFERS) evidence of FR-ANA-07.

    # load: 20 virtual users for 10 minutes (the first 2 dropped), raw samples in bench/results/<run>/raw/
    $py = "simulator\\.venv\\Scripts\\python"; $at = "2026-12-14T12:00:00Z"
    & $py bench\\scripts\\run_queries.py load --target optimised --at $at
    & $py bench\\scripts\\run_queries.py load --target b1 --at $at
    # BM-14: geometric mean of the p95 reduction of the optimised run against the B1 run
    & $py bench\\scripts\\run_queries.py compare <b1 run id> <optimised run id>
    # EXPLAIN plans of the statements each query runs (auto_explain, JSON) -> bench/results/explain/<target>/
    & $py bench\\scripts\\run_queries.py explain --target b1 --at $at

`--at` must equal ANALYTICS_CLOCK_FIXED of the running services (the API's "now" for Q1 and Q6), so that
every query reads the loaded dataset. Both services must be running: compose profiles core and bench. The
numbers are a rehearsal on the development machine unless run on the reference host of spec 13.1 (disclosed in
summary.json).
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
import time
import urllib.request
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from latency_report import report  # noqa: E402
from run_load import JMETER_IMAGE, NETWORK, environment  # noqa: E402
from smoke_test import DB, sql_in  # noqa: E402

# target -> (container, host on the compose network, host port, database)
TARGETS = {
    "optimised": ("telemetry-analytics-service", "analytics-service", 8082, "analytics_db"),
    "b1": ("telemetry-analytics-b1", "analytics-b1", 8087, "analytics_b1_db"),
}
QUERIES = ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7")
# optimised p95 targets of spec 13.2 (ms)
TARGET_P95_MS = {"Q1": 100, "Q2": 100, "Q3": 150, "Q4": 150, "Q5": 200, "Q6": 400, "Q7": 200}
VARIANTS = 10  # services / instances the query list rotates over, so the 20 users do not read one URL only


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def query_paths(at: datetime, services: list[str], instances: list[str]) -> list[tuple[str, str]]:
    """(label, path) of Q1..Q7 for each variant, interleaved Q1..Q7, Q1..Q7, ... (spec 13.2 query table)."""
    api = "/api/v1/analytics"
    lines = []
    for i in range(VARIANTS):
        svc, inst = services[i % len(services)], instances[i % len(instances)]

        def window(hours: float) -> str:
            return f"from={iso(at - timedelta(hours=hours))}&to={iso(at)}"

        lines += [
            ("Q1", f"{api}/services"),
            ("Q2", f"{api}/services/{svc}/series?metric=cpuUsagePercent&{window(1)}"),
            ("Q3", f"{api}/services/{svc}/series?metric=httpLatencyP95Ms&{window(24)}&maxPoints=300"),
            ("Q4", f"{api}/instances/{inst}/series?metric=cpuUsagePercent&{window(6)}"),
            ("Q5", f"{api}/anomalies?{window(24 * 7)}&bucket=1h"),
            ("Q6", f"{api}/top?metric=httpLatencyP95Ms&n=10&window=24h"),
            ("Q7", f"{api}/services/{svc}/series?metric=httpLatencyP95Ms&{window(24 * 30)}"),
        ]
    return lines


def pick(database: str, column: str, at: datetime) -> list[str]:
    """The first VARIANTS services or instances with rows in the hour before `at` (our own identifiers)."""
    out = sql_in(
        database,
        f"SELECT DISTINCT {column} FROM telemetry_event "  # noqa: S608 - column is one of two constants
        f"WHERE event_time >= '{iso(at - timedelta(hours=1))}' AND event_time < '{iso(at)}' "
        f"ORDER BY {column} LIMIT {VARIANTS}",
    )
    values = [v for v in out.split("\n") if v]
    if not values:
        raise SystemExit(
            f"no rows in {database} in the hour before {iso(at)}: load the dataset or change --at"
        )
    return values


def get(url: str, timeout: float = 120) -> tuple[int, bytes]:
    with urllib.request.urlopen(url, timeout=timeout) as response:  # noqa: S310 - our own localhost services
        return response.status, response.read()


def wait_ready(port: int, timeout: float = 180) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if json.loads(get(f"http://localhost:{port}/health/ready", 5)[1]).get("status") == "UP":
                return
        except OSError:
            pass
        time.sleep(2)
    raise SystemExit(f"service on port {port} not ready after {timeout:.0f} s")


# --------------------------------------------------------------------------------------------- load


def cmd_load(args: argparse.Namespace) -> int:
    _, host, port, database = TARGETS[args.target]
    at = datetime.fromisoformat(args.at.replace("Z", "+00:00"))
    run_id = args.run_id or f"lq-{args.target}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    outdir = ROOT / "bench" / "results" / run_id
    workdir = outdir / "raw"  # not in Git
    workdir.mkdir(parents=True, exist_ok=True)
    (workdir / "results.jtl").unlink(missing_ok=True)
    paths = query_paths(at, pick(database, "service_name", at), pick(database, "instance_id", at))
    (workdir / "queries.tsv").write_text("".join(f"{lbl}\t{p}\n" for lbl, p in paths), encoding="utf-8")
    (workdir / "plan.jmx").write_bytes((ROOT / "bench" / "jmeter" / "query-workload.jmx").read_bytes())
    for label, path in paths[: len(QUERIES)]:  # every query answers 200 before the load starts
        status, _ = get(f"http://localhost:{port}{path}")
        if status != 200:
            raise SystemExit(f"{label} answered {status}: {path}")
    rows = int(sql_in(database, "SELECT count(*) FROM telemetry_event"))
    print(f"[{run_id}] {args.threads} users for {args.duration} s against {host} ({rows:,} rows)", flush=True)
    cmd = [
        "docker", "run", "--rm", "--network", NETWORK, "-v", f"{workdir}:/work", JMETER_IMAGE,
        "-n", "-t", "/work/plan.jmx", "-l", "/work/results.jtl", "-j", "/work/jmeter.log",
        f"-Jhost={host}", "-Jport=8082", f"-Jduration={args.duration}", f"-Jthreads={args.threads}",
        "-Jqueries=/work/queries.tsv",
        "-Jjmeter.save.saveservice.output_format=csv", "-Jjmeter.save.saveservice.timestamp_format=ms",
    ]  # fmt: skip
    subprocess.run(cmd, check=True, timeout=args.duration + 300)  # noqa: S603 - fixed command list
    per_query = {q: asdict(report(workdir / "results.jtl", args.warmup, q)) for q in QUERIES}
    bm13 = {
        q: {
            "p95_ms": r["latency_ms"].get("p95"),
            "target_ms": TARGET_P95_MS[q],
            "met": r["latency_ms"].get("p95", math.inf) <= TARGET_P95_MS[q] and r["error_5xx_ratio"] == 0,
        }
        for q, r in per_query.items()
    }
    summary = {
        "run_id": run_id,
        "target": args.target,
        "at": iso(at),
        "rows": rows,
        "profile": {"threads": args.threads, "duration_s": args.duration, "warmup_s": args.warmup},
        "queries": dict(paths[: len(QUERIES)]),
        "per_query": per_query,
        "bm13": bm13,
        "environment": environment(),
    }
    (outdir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    for q in QUERIES:
        lat = per_query[q]["latency_ms"]
        print(
            f"  {q}: p50 {lat.get('p50', 0):8.1f} ms  p95 {lat.get('p95', 0):8.1f} ms"
            f"  ({per_query[q]['ok']} ok)"
        )
    return 0


# --------------------------------------------------------------------------------------------- compare


def geometric_mean(values: list[float]) -> float:
    return math.exp(sum(math.log(v) for v in values) / len(values))


def compare(baseline: dict, optimised: dict) -> dict:
    """BM-14: geometric mean of the per-query p95 ratios (optimised / B1), reported as a reduction; no query
    may be slower than in B1."""
    ratios, slower = {}, []
    for q in QUERIES:
        b = baseline["per_query"][q]["latency_ms"]["p95"]
        o = optimised["per_query"][q]["latency_ms"]["p95"]
        ratios[q] = o / b
        if o > b:
            slower.append(q)
    reduction = 1 - geometric_mean(list(ratios.values()))
    return {
        "baseline_run": baseline["run_id"],
        "optimised_run": optimised["run_id"],
        "p95_ratio_optimised_over_b1": ratios,
        "geometric_mean_reduction": reduction,
        "slower_queries": slower,
        "bm14_met": reduction >= 0.35 and not slower,
        "bm14_stretch_met": reduction >= 0.70 and not slower,
    }


def cmd_compare(args: argparse.Namespace) -> int:
    def load(run_id: str) -> dict:
        return json.loads((ROOT / "bench" / "results" / run_id / "summary.json").read_text(encoding="utf-8"))

    result = compare(load(args.baseline), load(args.optimised))
    out = ROOT / "bench" / "results" / f"bm14-{args.baseline}-vs-{args.optimised}.json"
    out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0


# --------------------------------------------------------------------------------------------- explain


def plans_in(log: str) -> list[dict]:
    """The JSON plans auto_explain wrote into a PostgreSQL log: a line '... plan:', then indented lines."""
    plans, current = [], None
    for line in log.splitlines():
        if line.rstrip().endswith("plan:"):
            current = []
            continue
        if current is not None:
            if line[:1] in ("\t", " ") or line.strip() in ("{", "}"):
                current.append(line)
                if line.rstrip() == "\t}" or line.rstrip() == "}":
                    plans.append(json.loads("\n".join(current)))
                    current = None
            else:
                current = None
    return plans


def wanted(plan: dict) -> bool:
    text = plan.get("Query Text", "")
    return "telemetry_event" in text or "cagg_" in text


def cmd_explain(args: argparse.Namespace) -> int:
    container, _, port, database = TARGETS[args.target]
    at = datetime.fromisoformat(args.at.replace("Z", "+00:00"))
    paths = query_paths(at, pick(database, "service_name", at), pick(database, "instance_id", at))[
        : len(QUERIES)
    ]
    settings = {
        "session_preload_libraries": "auto_explain",
        "auto_explain.log_min_duration": "0",
        "auto_explain.log_analyze": "on",
        "auto_explain.log_buffers": "on",
        "auto_explain.log_format": "json",
    }
    outdir = ROOT / "bench" / "results" / "explain" / args.target
    outdir.mkdir(parents=True, exist_ok=True)
    for key, value in settings.items():  # new connections of the analytics role in this database only
        sql_in(database, f"ALTER ROLE analytics IN DATABASE {database} SET {key} = '{value}'")
    try:
        subprocess.run(["docker", "restart", container], check=True, capture_output=True)  # noqa: S603,S607
        wait_ready(port)
        index = {}
        for label, path in paths:
            since = datetime.now(UTC)
            status, _ = get(f"http://localhost:{port}{path}")
            time.sleep(1.5)
            log = subprocess.run(  # noqa: S603 - fixed command list
                ["docker", "logs", "--since", since.isoformat(), DB],  # noqa: S607
                capture_output=True,
                text=True,
                check=True,
            )
            plans = [p for p in plans_in(log.stdout + log.stderr) if wanted(p)]
            (outdir / f"{label}.json").write_text(json.dumps(plans, indent=2) + "\n", encoding="utf-8")
            index[label] = {
                "path": path,
                "status": status,
                "statements": len(plans),
                "execution_ms": [round(p.get("Plan", {}).get("Actual Total Time", 0.0), 3) for p in plans],
                "top_nodes": [p.get("Plan", {}).get("Node Type") for p in plans],
            }
            print(f"  {label}: {len(plans)} statement(s), {index[label]['execution_ms']} ms")
        (outdir / "index.json").write_text(
            json.dumps({"target": args.target, "at": iso(at), "queries": index}, indent=2) + "\n",
            encoding="utf-8",
        )
    finally:
        sql_in(database, f"ALTER ROLE analytics IN DATABASE {database} RESET ALL")
        subprocess.run(["docker", "restart", container], check=True, capture_output=True)  # noqa: S603,S607
        wait_ready(port)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="command", required=True)
    load = sub.add_parser("load", help="run the LQ workload against one target")
    load.add_argument("--target", choices=sorted(TARGETS), required=True)
    load.add_argument("--at", required=True, help="the services' ANALYTICS_CLOCK_FIXED (RFC 3339)")
    load.add_argument("--threads", type=int, default=20, help="virtual users (spec: 20)")
    load.add_argument("--duration", type=int, default=600, help="seconds, warm-up included")
    load.add_argument("--warmup", type=float, default=120, help="seconds dropped from the report")
    load.add_argument("--run-id")
    load.set_defaults(func=cmd_load)
    cmp = sub.add_parser("compare", help="BM-14 from a B1 run and an optimised run")
    cmp.add_argument("baseline")
    cmp.add_argument("optimised")
    cmp.set_defaults(func=cmd_compare)
    exp = sub.add_parser("explain", help="EXPLAIN (ANALYZE, BUFFERS) of every statement Q1-Q7 run")
    exp.add_argument("--target", choices=sorted(TARGETS), required=True)
    exp.add_argument("--at", required=True)
    exp.set_defaults(func=cmd_explain)
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
