"""BM-08 (spec 13.4): LAT-INF p95 <= 100 ms and p99 <= 200 ms (stretch p99 <= 100 ms), measured two ways:

- consumer path: L1 (one event per request at --rate req/s) through the gateway; LAT-INF per event is the
  detection service's own histogram `detection_inference_latency_seconds` (from consumption to its scored
  record being produced, spec 4.3). Runs run_load.py (latency of the gateway and BM-06 accounting included)
  and reads the histogram at the end of the warm-up and at the end of the run;
- predict path: POST /v1/predict at --rate req/s, one event per request (the L1 corpus without the ingest
  envelope), JMeter on the compose network. LAT-INF = `detection_predict_duration_seconds` (request to
  response inside the service); the client-side latency is reported next to it.

    simulator\\.venv\\Scripts\\python bench\\scripts\\bm08.py --path consumer --rate 250 --duration 360
    simulator\\.venv\\Scripts\\python bench\\scripts\\bm08.py --path predict --rate 250 --duration 360

Percentiles from a histogram are interpolated inside a bucket (as Prometheus' histogram_quantile does); the
bucket bounds near the targets are 50, 75, 100, 150 and 200 ms. Results go to bench/results/<run id>/.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import run_load  # noqa: E402
from latency_report import report  # noqa: E402

DETECTION_METRICS = "http://localhost:8084/metrics"
CONSUMER_SERIES = "detection_inference_latency_seconds"
PREDICT_SERIES = "detection_predict_duration_seconds"
TARGET_P95_MS, TARGET_P99_MS, STRETCH_P99_MS = 100.0, 200.0, 100.0

_BUCKET = re.compile(r"^(?P<name>\w+)_bucket\{(?P<labels>[^}]*)\}\s+(?P<value>\S+)$")


def buckets(text: str, name: str, status: str | None = None) -> list[tuple[float, float]]:
    """(upper bound, cumulative count) of one histogram in Prometheus text format, sorted by bound."""
    out = []
    for line in text.splitlines():
        m = _BUCKET.match(line)
        if not m or m["name"] != name:
            continue
        labels = dict(re.findall(r'(\w+)="([^"]*)"', m["labels"]))
        if status is not None and labels.get("status") != status:
            continue
        le = labels["le"]
        out.append((math.inf if le == "+Inf" else float(le), float(m["value"])))
    return sorted(out)


def delta(after: list[tuple[float, float]], before: list[tuple[float, float]]) -> list[tuple[float, float]]:
    earlier = dict(before)
    return [(le, count - earlier.get(le, 0.0)) for le, count in after]


def quantile(cumulative: list[tuple[float, float]], q: float) -> float | None:
    """Histogram quantile with linear interpolation inside the bucket (seconds); None without samples."""
    total = cumulative[-1][1] if cumulative else 0.0
    if total <= 0:
        return None
    rank = q * total
    lower_bound, lower_count = 0.0, 0.0
    for le, count in cumulative:
        if count >= rank:
            if math.isinf(le):
                return lower_bound  # beyond the last finite bound: report that bound (an underestimate)
            if count == lower_count:
                return le
            return lower_bound + (le - lower_bound) * (rank - lower_count) / (count - lower_count)
        lower_bound, lower_count = le, count
    return lower_bound


def summary_of(cumulative: list[tuple[float, float]]) -> dict[str, float | None]:
    out: dict[str, float | None] = {"samples": cumulative[-1][1] if cumulative else 0.0}
    for name, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99)):
        value = quantile(cumulative, q)
        out[name] = None if value is None else round(value * 1000, 2)
    return out


def scrape() -> str:
    with urllib.request.urlopen(DETECTION_METRICS, timeout=5) as r:
        return r.read().decode()


def load_held(rate: float, throughput_rps: float, error_5xx_ratio: float) -> bool:
    """BM-08's condition is "at 250 requests/s": a run whose client did not reach the rate (95 %) or got
    server errors (BM-03: <= 0.1 %) measured an overloaded or failing service, whatever the latency says.
    Week 11: /v1/predict saturated at 108 requests/s while its in-service histogram looked fast."""
    return throughput_rps >= 0.95 * rate and error_5xx_ratio <= 0.001


def verdict(lat: dict[str, float | None], held: bool = True) -> dict[str, bool]:
    p95, p99 = lat.get("p95"), lat.get("p99")
    ok = held and p95 is not None and p99 is not None
    return {
        "must": ok and p95 <= TARGET_P95_MS and p99 <= TARGET_P99_MS,  # type: ignore[operator]
        "stretch": ok and p99 <= STRETCH_P99_MS,  # type: ignore[operator]
    }


def predict_corpus(ingest_corpus: Path, out: Path) -> int:
    """The L1 corpus as POST /v1/predict bodies: same events, without the ingest envelope."""
    n = 0
    with open(ingest_corpus, encoding="utf-8") as src, open(out, "w", encoding="utf-8", newline="\n") as dst:
        for line in src:
            key, body, number = line.rstrip("\n").split("\t")
            events = json.dumps({"events": json.loads(body)["events"]}, separators=(",", ":"))
            dst.write(f"{key}\t{events}\t{number}\n")
            n += 1
    return n


def run_consumer(args: argparse.Namespace, outdir: Path) -> dict:
    snapshots: dict[str, str] = {}
    original = run_load.run_jmeter

    def with_snapshots(*a, **kw):
        timer = threading.Timer(args.warmup, lambda: snapshots.__setitem__("warm", scrape()))
        timer.start()
        try:
            original(*a, **kw)
        finally:
            timer.cancel()
        time.sleep(5)  # let the last micro-batches of the run be scored
        snapshots["end"] = scrape()

    run_load.run_jmeter = with_snapshots
    try:
        code = run_load.main(
            [
                "--target", "platform", "--rate", str(args.rate), "--duration", str(args.duration),
                "--warmup", str(args.warmup), "--run-id", outdir.name,
            ]
        )  # fmt: skip
    finally:
        run_load.run_jmeter = original
    load = json.loads((outdir / "summary.json").read_text(encoding="utf-8"))
    lat = summary_of(
        delta(buckets(snapshots["end"], CONSUMER_SERIES), buckets(snapshots["warm"], CONSUMER_SERIES))
    )
    client = load["latency"]
    held = code == 0 and load_held(args.rate, client["throughput_rps"], client["error_5xx_ratio"])
    return {
        "lat_inf_ms": lat,
        "verdict": verdict(lat, held),
        "load_run_passed": code == 0,
        "load_summary": load,
    }


def run_predict(args: argparse.Namespace, outdir: Path) -> dict:
    workdir = outdir / "raw"
    workdir.mkdir(parents=True, exist_ok=True)
    for old in ("results.jtl", "jmeter.log"):
        (workdir / old).unlink(missing_ok=True)
    requests = math.ceil(args.rate * args.duration * 1.05) + 100
    subprocess.run(  # noqa: S603 - fixed command list
        [sys.executable, str(ROOT / "bench" / "scripts" / "make_corpus.py"), "--requests", str(requests),
         "--out", str(workdir / "ingest.tsv")],
        check=True,
    )  # fmt: skip
    predict_corpus(workdir / "ingest.tsv", workdir / "corpus.tsv")
    (workdir / "ingest.tsv").unlink()
    (workdir / "plan.jmx").write_bytes((ROOT / "bench" / "jmeter" / "ingest-open-model.jmx").read_bytes())
    threads = max(50, math.ceil(args.rate * 0.4))
    cmd = [
        "docker", "run", "--rm", "--network", run_load.NETWORK, "-v", f"{workdir}:/work",
        run_load.JMETER_IMAGE,
        "-n", "-t", "/work/plan.jmx", "-l", "/work/results.jtl", "-j", "/work/jmeter.log",
        "-Jhost=detection-service", "-Jport=8084", "-Jpath=/v1/predict", f"-Jrate={args.rate}",
        f"-Jduration={args.duration}", f"-Jthreads={threads}", "-Jcorpus=/work/corpus.tsv",
        "-Jsample_variables=line",
        "-Jjmeter.save.saveservice.output_format=csv", "-Jjmeter.save.saveservice.timestamp_format=ms",
    ]  # fmt: skip
    snapshots: dict[str, str] = {}
    timer = threading.Timer(args.warmup + 8, lambda: snapshots.__setitem__("warm", scrape()))  # JVM start
    timer.start()
    try:
        subprocess.run(cmd, check=True, timeout=args.duration + 300)  # noqa: S603 - fixed command list
    finally:
        timer.cancel()
    snapshots["end"] = scrape()
    (workdir / "corpus.tsv").unlink()
    client = report(workdir / "results.jtl", args.warmup)
    lat = summary_of(
        delta(
            buckets(snapshots["end"], PREDICT_SERIES, "200"),
            buckets(snapshots.get("warm", ""), PREDICT_SERIES, "200"),
        )
    )
    held = load_held(args.rate, client.throughput_rps, client.error_5xx_ratio)
    return {
        "lat_inf_ms": lat,
        "verdict": verdict(lat, held),
        "load_held": held,
        "client": {
            "throughput_rps": client.throughput_rps,
            "status_counts": client.status_counts,
            "latency_ms": client.latency_ms,
            "error_5xx_ratio": client.error_5xx_ratio,
        },
        "profile": {
            "rate_rps": args.rate,
            "duration_s": args.duration,
            "warmup_s": args.warmup,
            "threads": threads,
        },
        "environment": run_load.environment(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--path", choices=("consumer", "predict"), required=True)
    parser.add_argument("--rate", type=float, default=250)
    parser.add_argument(
        "--duration", type=int, default=3900, help="seconds, warm-up included (spec L1: 65 min)"
    )
    parser.add_argument("--warmup", type=float, default=300)
    parser.add_argument("--run-id")
    args = parser.parse_args(argv)
    run_id = args.run_id or f"bm08-{args.path}-{args.rate:g}rps-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    outdir = ROOT / "bench" / "results" / run_id
    outdir.mkdir(parents=True, exist_ok=True)
    result = run_consumer(args, outdir) if args.path == "consumer" else run_predict(args, outdir)
    result = {"benchmark": "BM-08", "path": args.path, "run_id": run_id, **result}
    name = "bm08.json" if args.path == "consumer" else "summary.json"
    (outdir / name).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    lat = result["lat_inf_ms"]
    print(
        f"[{run_id}] LAT-INF p50 {lat['p50']} ms, p95 {lat['p95']} ms, p99 {lat['p99']} ms "
        f"-> {result['verdict']}"
    )
    return 0 if result["verdict"]["must"] else 1


if __name__ == "__main__":
    sys.exit(main())
