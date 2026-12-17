"""Shared test fixtures.

The contract files come from libs/telemetry-contracts, the same files the gateway and the simulator test.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

SERVICE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SERVICE_DIR / "src"))  # lets pytest run without installing the package

from detection_service.config import Settings  # noqa: E402
from detection_service.scoring import RAW_SCHEMA, SCORED_SCHEMA, load_validator  # noqa: E402

CONTRACTS = Settings().contracts_dir


@pytest.fixture(scope="session")
def raw_validator():
    return load_validator(CONTRACTS, RAW_SCHEMA)


@pytest.fixture(scope="session")
def scored_validator():
    return load_validator(CONTRACTS, SCORED_SCHEMA)


@pytest.fixture
def raw_example() -> dict:
    return json.loads((CONTRACTS / "examples" / "raw-event.json").read_text(encoding="utf-8"))


REPO = SERVICE_DIR.parents[1]
REGISTRY = REPO / "ml" / "registry"  # the committed, registered artefacts (rc.1 and later)
REGISTERED = ("telemetry-anomaly", "1.0.0-rc.1")


def build_registry(root: Path, *, version: str = "9.9.9", status: str = "VERIFIED", seed: int = 3) -> Path:
    """A small but real registry folder: a fitted Pipeline over the 62 features (LR, so it is fast), a
    baseline table and a manifest with true hashes and the installed library versions."""
    import joblib
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    from telemetry_features.features import BASELINE, FEATURE_NAMES, FEATURE_SET_VERSION, BaselineTable

    from detection_service.registry import installed_versions, sha256

    rng = np.random.default_rng(seed)
    x = rng.normal(size=(400, len(FEATURE_NAMES)))
    y = (x[:, FEATURE_NAMES.index("p95_ms")] > 1.0).astype(int)  # "anomalous" = high latency
    pipe = Pipeline([("scale", StandardScaler()), ("model", LogisticRegression())]).fit(x, y)
    folder = root / "telemetry-anomaly" / version
    folder.mkdir(parents=True)
    joblib.dump(pipe, folder / "pipeline.joblib")
    hours = np.arange(200) % 24
    table = BaselineTable.fit(["checkout-api"] * 200, hours, rng.normal(size=(200, len(BASELINE))))
    pq.write_table(pa.table(table.to_columns()), folder / "baseline_table.parquet")
    files = {f: sha256(folder / f) for f in ("pipeline.joblib", "baseline_table.parquet")}
    manifest = {
        "name": "telemetry-anomaly",
        "version": version,
        "status": status,
        "featureSetVersion": FEATURE_SET_VERSION,
        "featureNames": list(FEATURE_NAMES),
        "threshold": 0.5,
        "libraries": installed_versions(),
        "files": files,
    }
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    return folder


RAW_EXAMPLE = json.loads((CONTRACTS / "examples" / "raw-event.json").read_text(encoding="utf-8"))
START_MS = 1_765_699_200_000  # 2025-12-14T08:00:00Z


def iso(ms: int) -> str:
    from datetime import UTC, datetime

    moment = datetime.fromtimestamp(ms / 1000, tz=UTC)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def series(n: int, seed: int = 5, spike_from: int | None = None) -> tuple[dict, list[int]]:
    """A plausible series of one instance in the feature library's raw names; optionally a latency and
    error spike from sample `spike_from` on."""
    import numpy as np

    rng = np.random.default_rng(seed)
    t = [START_MS + i * 15_000 + int(rng.integers(-200, 200)) for i in range(n)]
    raw = {
        "cpu_usage_pct": np.round(35 + 5 * rng.random(n), 2),
        "mem_used_bytes": np.round(9e8 + 5e7 * rng.random(n)),
        "mem_limit_bytes": np.full(n, 2147483648.0),
        "net_rx_bps": np.round(1.8e6 + 1e5 * rng.random(n), 1),
        "net_tx_bps": np.round(2.2e6 + 1e5 * rng.random(n), 1),
        "disk_read_bps": np.round(2e4 * rng.random(n), 1),
        "disk_write_bps": np.round(1.4e5 * rng.random(n), 1),
        "active_threads": np.round(110 + 10 * rng.random(n)),
        "http_rps": np.round(340 + 10 * rng.random(n), 3),
        "http_error_pct": np.round(0.3 + 0.2 * rng.random(n), 3),
        "http_p95_ms": np.round(180 + 10 * rng.random(n), 1),
        "gc_pause_ms_min": np.round(90 + 10 * rng.random(n), 1),
    }
    if spike_from is not None:
        raw["http_p95_ms"][spike_from:] *= 8
        raw["http_error_pct"][spike_from:] += 12
        raw["cpu_usage_pct"][spike_from:] = np.minimum(raw["cpu_usage_pct"][spike_from:] * 2.4, 100)
    return raw, t


def events_of(raw: dict, times: list[int], instance: str = "checkout-api-07", service: str = "checkout-api"):
    """Contract records (telemetry.raw.v1) of a series."""
    import uuid

    from telemetry_features.features import CONTRACT_METRICS

    out = []
    for i, t in enumerate(times):
        event = json.loads(json.dumps(RAW_EXAMPLE))
        event["eventId"] = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{instance}/{i}"))
        event["timestamp"] = iso(t)
        event["receivedAt"] = iso(t + 500)
        event["resource"].update(instanceId=instance, serviceName=service)
        metrics = {}
        for contract, name in CONTRACT_METRICS:
            value = float(raw[name][i])
            is_int = contract in ("memoryUsedBytes", "memoryLimitBytes", "activeThreadCount")
            metrics[contract] = int(value) if is_int else value
        event["metrics"] = metrics
        out.append(event)
    return out
