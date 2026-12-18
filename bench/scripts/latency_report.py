"""Latency and error report from JMeter's raw samples (spec 13.1, method 2: percentiles from raw samples,
offline).

    simulator\\.venv\\Scripts\\python bench\\scripts\\latency_report.py results.jtl --warmup 300

Reads the CSV that `jmeter -n -l` writes, drops the warm-up (spec 13.1 method 3: the first 5 minutes), and
computes LAT-ING percentiles (spec 4.3: t_ack - t_send as seen by the client) with NumPy from the successful
samples, the status-code counts, and the 5xx ratio of BM-03 (intentional 4xx and 429 excluded: they are not
counted as errors).
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np

PERCENTILES = (50, 90, 95, 99, 99.9)


@dataclass
class LatencyReport:
    samples_total: int
    samples_measured: int  # after the warm-up
    warmup_s: float
    window_s: float
    throughput_rps: float  # measured samples / window
    ok: int  # 2xx
    status_counts: dict[str, int] = field(default_factory=dict)
    error_5xx_ratio: float = 0.0  # BM-03
    latency_ms: dict[str, float] = field(default_factory=dict)  # of the 2xx samples

    def passes(
        self, p95_ms: float | None = None, p99_ms: float | None = None, max_5xx: float = 0.001
    ) -> bool:
        if self.ok == 0:
            return False
        if p95_ms is not None and self.latency_ms["p95"] > p95_ms:
            return False
        if p99_ms is not None and self.latency_ms["p99"] > p99_ms:
            return False
        return self.error_5xx_ratio <= max_5xx


def read_samples(path: Path, label: str | None = None) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """(start timestamps in ms, elapsed ms, response codes) of every sample (or of the samples of one sampler
    `label`, e.g. Q3 of the query workload), in file order."""
    starts, elapsed, codes = [], [], []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if label is not None and row["label"] != label:
                continue
            starts.append(int(row["timeStamp"]))
            elapsed.append(int(row["elapsed"]))
            codes.append(row["responseCode"])
    return np.array(starts, dtype=np.int64), np.array(elapsed, dtype=np.int64), codes


def report(path: Path, warmup_s: float, label: str | None = None) -> LatencyReport:
    starts, elapsed, codes = read_samples(path, label)
    if len(starts) == 0:
        return LatencyReport(0, 0, warmup_s, 0.0, 0.0, 0)
    begin = int(starts.min())
    keep = starts >= begin + int(warmup_s * 1000)
    kept_codes = [c for c, k in zip(codes, keep, strict=True) if k]
    counts = Counter(kept_codes)
    ok_mask = keep & np.array([c.startswith("2") for c in codes])
    window_s = max((int(starts[keep].max()) - begin) / 1000 - warmup_s, 1e-9) if keep.any() else 0.0
    measured = int(keep.sum())
    server_errors = sum(n for c, n in counts.items() if c.startswith("5"))
    latency = {}
    if ok_mask.any():
        values = elapsed[ok_mask]
        for p in PERCENTILES:
            latency[f"p{p:g}"] = float(np.percentile(values, p))
        latency["max"] = float(values.max())
        latency["mean"] = float(values.mean())
    return LatencyReport(
        samples_total=len(starts),
        samples_measured=measured,
        warmup_s=warmup_s,
        window_s=round(window_s, 3),
        throughput_rps=round(measured / window_s, 2) if window_s else 0.0,
        ok=int(ok_mask.sum()),
        status_counts=dict(sorted(counts.items())),
        error_5xx_ratio=server_errors / measured if measured else 0.0,
        latency_ms=latency,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("jtl", type=Path)
    parser.add_argument(
        "--warmup", type=float, default=300.0, help="seconds dropped at the start (spec: 300)"
    )
    parser.add_argument("--p95", type=float, help="target p95 in ms (e.g. 40 for BM-01)")
    parser.add_argument("--p99", type=float, help="target p99 in ms (e.g. 100 for BM-01)")
    args = parser.parse_args(argv)
    r = report(args.jtl, args.warmup)
    print(json.dumps(asdict(r), indent=2))
    if args.p95 is not None or args.p99 is not None:
        return 0 if r.passes(args.p95, args.p99) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
