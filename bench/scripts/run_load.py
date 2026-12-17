"""One load run against the platform gateway or baseline B0 (spec 13.1), with latency report and event
accounting.

    simulator\\.venv\\Scripts\\python bench\\scripts\\run_load.py --target platform --rate 250 \\
        --duration 120 --warmup 30

Steps: build a fresh corpus (make_corpus.py), note the stored counts, run the JMeter plan in a container on
the compose network (alpine/jmeter, open model), compute LAT-ING percentiles from the raw samples
(latency_report.py), then reconcile every event (BM-06): requests sent = samples written, accepted events =
records on telemetry.raw.v1 = accepted eventIds with a row in telemetry_event within 60 s of the run end, no
duplicate rows (B0: answered 200 = rows in baseline_db). Raw files go to bench/results/<run id>/raw/ (not in
Git);
summary.json next to it holds the numbers and the environment disclosure of spec 13.1. The stack must be
running (profile core, plus bench for B0).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import subprocess
import sys
import time
from collections.abc import Collection
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from latency_report import report  # noqa: E402
from smoke_test import DB, sql_in, topic_records  # noqa: E402

JMETER_IMAGE = "alpine/jmeter:5.6.3"
NETWORK = "telemetry_default"
TARGETS = {
    # target -> (host on the compose network, port, database, success status)
    "platform": ("ingestion-gateway", 8081, "analytics_db", "202"),
    "b0": ("baseline-sri", 8085, "baseline_db", "200"),
}
DRAIN_S = 60  # BM-06: stored within 60 s of the run end


def stored_rows(database: str) -> tuple[int, int]:
    rows, distinct = sql_in(
        database, "SELECT count(*) || ' ' || count(DISTINCT event_id) FROM telemetry_event"
    ).split()
    return int(rows), int(distinct)


def sent_lines(results: Path) -> dict[int, str]:
    """Corpus line -> response code of every request JMeter sent (the `line` column, sample_variables)."""
    with open(results, newline="", encoding="utf-8") as fh:
        return {int(row["line"]): row["responseCode"] for row in csv.DictReader(fh)}


def events_of(corpus: Path, lines: Collection[int]) -> tuple[str, str, list[str]]:
    """(earliest, latest event timestamp, distinct eventIds) of the given corpus lines. Min and max, not first
    and last: the simulator's sensor jitter (B5) moves timestamps a little around the interval, so the first
    line is not always the earliest event (week 7: 157 events were missed that way)."""
    wanted = set(lines)
    stamps: list[datetime] = []
    ids: dict[str, None] = {}
    with open(corpus, encoding="utf-8") as fh:
        for n, line in enumerate(fh):
            if n in wanted:
                for e in json.loads(line.split("\t")[1])["events"]:
                    stamps.append(parse_ts(e["timestamp"]))
                    ids[e["eventId"]] = None
    if not stamps:
        return "", "", []
    return iso(min(stamps)), iso(max(stamps)), list(ids)


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def iso(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def stored_of(database: str, ids: list[str]) -> int:
    """How many of these eventIds have a row. By id, not by time window: the deterministic simulator re-sends
    eventIds of earlier runs (de-duplicated by the primary key), and earlier runs may have rows in the same
    time window (week 11: the smoke test's 41,188 rows made a window count 6 too high)."""
    script = "CREATE TEMP TABLE sent (id uuid PRIMARY KEY);\nCOPY sent FROM STDIN;\n"
    script += "\n".join(ids) + "\n\\.\n"
    script += "SELECT count(*) FROM telemetry_event t JOIN sent s ON s.id = t.event_id;\n"
    cmd = ["docker", "exec", "-i", DB, "psql", "-U", "postgres", "-d", database]
    cmd += ["-qtA", "-v", "ON_ERROR_STOP=1"]
    out = subprocess.run(  # noqa: S603 - fixed command list, ids from our own corpus
        cmd, input=script, capture_output=True, text=True, check=True, timeout=120
    )
    return int(out.stdout.split()[-1])


def run_jmeter(workdir: Path, host: str, port: int, rate: float, duration: int, threads: int) -> None:
    cmd = [
        "docker", "run", "--rm", "--network", NETWORK, "-v", f"{workdir}:/work", JMETER_IMAGE,
        "-n", "-t", "/work/plan.jmx", "-l", "/work/results.jtl", "-j", "/work/jmeter.log",
        f"-Jhost={host}", f"-Jport={port}", f"-Jrate={rate}", f"-Jduration={duration}",
        f"-Jthreads={threads}",
        "-Jcorpus=/work/corpus.tsv", "-Jsample_variables=line",
        "-Jjmeter.save.saveservice.output_format=csv", "-Jjmeter.save.saveservice.timestamp_format=ms",
    ]  # fmt: skip
    subprocess.run(cmd, check=True, timeout=duration + 300)  # noqa: S603 - fixed command list


def docker_out(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout  # noqa: S603,S607


def environment() -> dict:
    """Disclosure of spec 13.1: host, Docker, component images."""
    info = json.loads(docker_out("info", "--format", "{{json .}}"))
    images = docker_out("ps", "--format", "{{.Names}} {{.Image}}").split("\n")
    return {
        "host": platform.platform(),
        "python": platform.python_version(),
        "docker": info.get("ServerVersion"),
        "docker_cpus": info.get("NCPU"),
        "docker_memory_bytes": info.get("MemTotal"),
        "containers": sorted(line for line in images if line.startswith("telemetry-")),
        "jmeter_image": JMETER_IMAGE,
        "reference_host": False,  # spec 13.1 asks for a 16 vCPU / 32 GiB Linux host; say when it was not used
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--target", choices=sorted(TARGETS), required=True)
    parser.add_argument("--rate", type=float, required=True, help="requests per second (1 event each)")
    parser.add_argument("--duration", type=int, required=True, help="seconds, warm-up included")
    parser.add_argument(
        "--warmup", type=float, default=300, help="seconds dropped from the report (spec: 300)"
    )
    parser.add_argument("--threads", type=int, help="JMeter thread pool (default: max(50, rate x 0.4))")
    parser.add_argument("--run-id", help="default: <target>-<rate>-<UTC time>")
    args = parser.parse_args(argv)

    host, port, database, ok_code = TARGETS[args.target]
    run_id = args.run_id or f"{args.target}-{args.rate:g}rps-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    outdir = ROOT / "bench" / "results" / run_id  # summary.json is kept in Git, raw/ is not (.gitignore)
    workdir = outdir / "raw"
    workdir.mkdir(parents=True, exist_ok=True)
    for old in ("results.jtl", "jmeter.log"):  # JMeter appends to an existing results file
        (workdir / old).unlink(missing_ok=True)
    threads = args.threads or max(50, math.ceil(args.rate * 0.4))  # >= 2 x rate x p99 for p99 up to 200 ms

    requests = math.ceil(args.rate * args.duration * 1.05) + 100
    subprocess.run(  # noqa: S603 - fixed command list
        [sys.executable, str(ROOT / "bench" / "scripts" / "make_corpus.py"), "--requests", str(requests),
         "--out", str(workdir / "corpus.tsv")],
        check=True,
    )  # fmt: skip
    (workdir / "plan.jmx").write_bytes((ROOT / "bench" / "jmeter" / "ingest-open-model.jmx").read_bytes())

    raw_before = topic_records("telemetry.raw.v1") if args.target == "platform" else 0
    rows_before, _ = stored_rows(database)
    started = datetime.now(UTC)
    print(f"[{run_id}] JMeter: {args.rate:g} req/s for {args.duration} s against {host}:{port}", flush=True)
    run_jmeter(workdir, host, port, args.rate, args.duration, threads)
    ended = datetime.now(UTC)

    latency = report(workdir / "results.jtl", args.warmup)
    from latency_report import read_samples

    _, _, codes = read_samples(workdir / "results.jtl")
    sent = sent_lines(workdir / "results.jtl")
    accepted = sum(1 for c in codes if c == ok_code)

    # BM-06: every accepted event is stored within 60 s of the run end. Counted by eventId over the corpus
    # lines JMeter reports as sent and accepted, so rows of earlier runs (the simulator is deterministic and
    # re-sends their eventIds, de-duplicated by the primary key) neither hide nor add a loss.
    first, last, all_ids = events_of(workdir / "corpus.tsv", sent)
    ids = events_of(workdir / "corpus.tsv", [n for n, c in sent.items() if c == ok_code])[2]
    events_sent = len(all_ids)
    deadline = time.monotonic() + DRAIN_S
    stored = stored_of(database, ids)
    while time.monotonic() < deadline and stored < accepted:
        time.sleep(2)
        stored = stored_of(database, ids)
    rows, distinct = stored_rows(database)
    accounting = {
        "requests_sent": len(codes),
        "events_sent": events_sent,
        "accepted_events": accepted,
        "other_status": len(codes) - accepted,
        "raw_records_added": topic_records("telemetry.raw.v1") - raw_before
        if args.target == "platform"
        else None,
        "rows_added": rows - rows_before,
        "sent_window": [first, last],
        "distinct_event_ids_accepted": len(ids),
        "stored_of_accepted_within_60s": stored,
        "duplicate_rows": rows - distinct,
    }
    # every request JMeter wrote is a corpus line it sent; every accepted event of them has a row
    ok = len(sent) == len(codes) and stored == len(ids) == accepted and accounting["duplicate_rows"] == 0
    if args.target == "platform":
        ok = ok and accounting["raw_records_added"] == accepted
    summary = {
        "run_id": run_id,
        "target": args.target,
        "profile": {
            "rate_rps": args.rate,
            "duration_s": args.duration,
            "warmup_s": args.warmup,
            "threads": threads,
        },
        "started": started.isoformat(),
        "ended": ended.isoformat(),
        "latency": asdict(latency),
        "accounting": accounting,
        "accounting_ok": ok,
        # a run passes when nothing is lost AND the server errors stay within BM-03 (<= 0.1 %)
        "passed": ok and accepted > 0 and latency.error_5xx_ratio <= 0.001,
        "environment": environment(),
    }
    (outdir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    (workdir / "corpus.tsv").unlink()  # regenerable from the seed; large
    lat = latency.latency_ms
    print(
        f"[{run_id}] {latency.throughput_rps} req/s measured, p50 {lat.get('p50', 0):.1f} ms, "
        f"p95 {lat.get('p95', 0):.1f} ms, p99 {lat.get('p99', 0):.1f} ms, 5xx {latency.error_5xx_ratio:.4%}; "
        f"accounting {'OK' if ok else 'MISMATCH'} {accounting} "
        f"-> {'PASSED' if summary['passed'] else 'FAILED'}"
    )
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
