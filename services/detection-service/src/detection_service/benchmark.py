"""BM-07 (spec 13.4): LAT-MODEL p99 = duration of predict_proba for one micro-batch of 64 rows, target
<= 20 ms on 2 vCPU (stretch 10 ms). Also times the whole Scorer.score of a micro-batch (windows, features,
model): the part of LAT-INF that the service itself spends.

Run inside the detection image so the libraries, the one-thread setting and the CPU limit are those of
production (PowerShell, from the repository root):

    docker run --rm --cpus 2 -v "${PWD}/ml/registry:/app/registry:ro" -e DETECTION_ALLOW_STAGED=true `
      --entrypoint python telemetry/detection-service:1.0.0 -m detection_service.benchmark --repeats 2000

The windows are synthetic but plausible (64 instances, 60 samples each, values in the ranges of the fleet
simulator). A tree model's cost does not depend much on the values; the row count and the model do.
Prints one JSON object.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import time
from datetime import UTC, datetime
from typing import Any

import numpy as np
from telemetry_features.features import WINDOW, compute, sample_from_contract, stack, window_from_samples
from threadpoolctl import threadpool_limits

from .config import Settings
from .registry import load_verified
from .scorer import Scorer

START_MS = 1_765_699_200_000
STEP_MS = 15_000


def synthetic_events(instances: int, samples: int, seed: int = 42) -> list[list[dict[str, Any]]]:
    """`samples` contract events per instance, as lists in time order."""
    rng = np.random.default_rng(seed)
    out = []
    for i in range(instances):
        base = rng.uniform(0.5, 1.5)
        events = []
        for k in range(samples):
            t = START_MS + k * STEP_MS
            moment = datetime.fromtimestamp(t / 1000, tz=UTC)
            events.append(
                {
                    "eventId": f"00000000-0000-4000-8000-{i:06d}{k:06d}",
                    "timestamp": moment.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    "resource": {
                        "serviceName": "checkout-api",
                        "instanceId": f"checkout-api-{i:02d}",
                        "environment": "prod",
                        "region": "eu-south-1",
                    },
                    "metrics": {
                        "cpuUsagePercent": float(min(100, 35 * base + 5 * rng.random())),
                        "memoryUsedBytes": int(9e8 * base),
                        "memoryLimitBytes": 2147483648,
                        "networkRxBytesPerSec": float(1.8e6 * base),
                        "networkTxBytesPerSec": float(2.2e6 * base),
                        "diskReadBytesPerSec": float(2e4 * rng.random()),
                        "diskWriteBytesPerSec": float(1.4e5 * rng.random()),
                        "activeThreadCount": int(110 * base),
                        "httpRequestsPerSec": float(340 * base),
                        "httpErrorRatePercent": float(0.4 * rng.random()),
                        "httpLatencyP95Ms": float(180 * base + 10 * rng.random()),
                        "gcPauseMsPerMin": float(90 + 10 * rng.random()),
                    },
                }
            )
        out.append(events)
    return out


def percentiles(values_s: list[float]) -> dict[str, float]:
    a = np.asarray(values_s) * 1000.0
    return {
        "p50": round(float(np.percentile(a, 50)), 3),
        "p95": round(float(np.percentile(a, 95)), 3),
        "p99": round(float(np.percentile(a, 99)), 3),
        "max": round(float(a.max()), 3),
        "mean": round(float(a.mean()), 3),
    }


def run(settings: Settings, batch: int, repeats: int, warmup: int) -> dict[str, Any]:
    model = load_verified(
        settings.registry_dir,
        settings.model_name,
        settings.model_version,
        allow_staged=settings.allow_staged,
        loaded_at=datetime.now(UTC),
    )
    series = synthetic_events(batch, WINDOW + repeats + warmup)
    model_s: list[float] = []
    score_s: list[float] = []
    with threadpool_limits(limits=1):  # as the service runs (__main__.py)
        # LAT-MODEL: predict_proba of 64 full-window feature rows
        windows = []
        for events in series:
            samples = [sample_from_contract(e["metrics"]) for e in events[:WINDOW]]
            times = [START_MS + k * STEP_MS for k in range(WINDOW)]
            windows.append(window_from_samples(samples, times))
        w, t = stack(windows)
        features = compute(w, t, ["checkout-api"] * batch, model.baseline).astype(np.float32)
        for k in range(warmup + repeats):
            started = time.perf_counter()
            model.pipeline.predict_proba(features)
            if k >= warmup:
                model_s.append(time.perf_counter() - started)
        # whole Scorer.score of a micro-batch: one new sample of each of the 64 instances
        scorer = Scorer(model)
        for k in range(WINDOW):
            scorer.score([events[k] for events in series])  # fill the windows (not timed)
        for k in range(WINDOW, WINDOW + warmup + repeats):
            micro = [events[k] for events in series]
            started = time.perf_counter()
            scorer.score(micro)
            if k >= WINDOW + warmup:
                score_s.append(time.perf_counter() - started)
    model_p = percentiles(model_s)
    return {
        "benchmark": "BM-07",
        "segment": "LAT-MODEL",
        "model": f"{model.name}/{model.version}",
        "batch_rows": batch,
        "repeats": repeats,
        "warmup": warmup,
        "lat_model_ms": model_p,
        "scorer_micro_batch_ms": percentiles(score_s),
        "target_p99_ms": 20.0,
        "stretch_p99_ms": 10.0,
        "passed": model_p["p99"] <= 20.0,
        "environment": {
            "python": platform.python_version(),
            "machine": platform.machine(),
            "os_cpu_count": os.cpu_count(),
            "cpu_limit": _cgroup_cpus(),
            "omp_num_threads": os.environ.get("OMP_NUM_THREADS"),
        },
    }


def _cgroup_cpus() -> float | None:
    """The container's CPU limit (cgroup v2 cpu.max), or None outside a limited container."""
    try:
        quota, period = open("/sys/fs/cgroup/cpu.max", encoding="ascii").read().split()  # noqa: SIM115
    except (OSError, ValueError):
        return None
    return None if quota == "max" else int(quota) / int(period)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BM-07: LAT-MODEL of the registered model")
    parser.add_argument("--batch", type=int, default=64)
    parser.add_argument("--repeats", type=int, default=2000)
    parser.add_argument("--warmup", type=int, default=100)
    args = parser.parse_args(argv)
    result = run(Settings.from_env(), args.batch, args.repeats, args.warmup)
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
