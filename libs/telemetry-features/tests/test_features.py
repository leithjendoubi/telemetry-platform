"""Feature set v1: count, parity (offline = online windows), causality, baseline table, golden values."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest

from telemetry_features import features as F

GOLDEN = Path(__file__).parent / "golden-features-v1.json"
START_MS = 1_765_065_600_000  # 2025-12-07T00:00:00Z


def series(n: int, seed: int = 7) -> tuple[dict[str, np.ndarray], np.ndarray]:
    rng = np.random.default_rng(seed)
    t = START_MS + np.arange(n) * 15_000 + rng.integers(-300, 300, n)
    raw = {
        "cpu_usage_pct": 30 + 10 * rng.random(n) + np.linspace(0, 20, n),
        "mem_used_bytes": 4e8 + 1e8 * rng.random(n),
        "mem_limit_bytes": np.full(n, 1e9),
        "net_rx_bps": 1e5 * rng.random(n),
        "net_tx_bps": 2e5 * rng.random(n),
        "disk_read_bps": 1e4 * rng.random(n),
        "disk_write_bps": 3e4 * rng.random(n),
        "active_threads": rng.integers(20, 80, n).astype(float),
        "http_rps": 50 + 20 * rng.random(n),
        "http_error_pct": rng.random(n),
        "http_p95_ms": 120 + 60 * rng.random(n),
        "gc_pause_ms_min": 5 * rng.random(n),
    }
    return raw, t.astype(np.float64)


def baseline() -> F.BaselineTable:
    raw, t = series(24 * 240, seed=3)
    t = START_MS + np.arange(len(t)) * 15_000.0
    v = F.transform(raw)
    values = np.column_stack([v[m] for m in F.BASELINE])
    hours = ((t // 3_600_000) % 24).astype(np.int64)
    services = ["checkout-api" if i % 2 else "search-api" for i in range(len(t))]
    return F.BaselineTable.fit(services, hours, values)


def test_sixty_two_unique_names() -> None:
    assert len(F.FEATURE_NAMES) == 62
    assert len(set(F.FEATURE_NAMES)) == 62
    raw, t = series(5)
    assert F.featurise_series(raw, t, "checkout-api", baseline()).shape == (5, 62)


def test_offline_equals_online() -> None:
    """Training (sliding view over a series) and serving (one window per sample) give the same numbers."""
    raw, t = series(150)
    table = baseline()
    offline = F.featurise_series(raw, t, "checkout-api", table)
    samples = [{m: float(raw[m][i]) for m in F.RAW_METRICS} for i in range(150)]
    online = np.vstack(
        [
            F.compute(*F.window_from_samples(samples[: i + 1], t[: i + 1]), ["checkout-api"], table)
            for i in range(150)
        ]
    )
    np.testing.assert_allclose(online, offline, rtol=1e-12, atol=1e-12)


def test_micro_batch_equals_single() -> None:
    raw, t = series(80)
    table = baseline()
    samples = [{m: float(raw[m][i]) for m in F.RAW_METRICS} for i in range(80)]
    windows = [F.window_from_samples(samples[: i + 1], t[: i + 1]) for i in (0, 10, 79)]
    batch = F.compute(*F.stack(windows), ["checkout-api", "search-api", "new-api"], table)
    for row, (w, svc) in enumerate(zip(windows, ["checkout-api", "search-api", "new-api"], strict=True)):
        np.testing.assert_allclose(batch[row], F.compute(*w, [svc], table)[0])


def test_causal() -> None:
    """Changing the future never changes a past feature row."""
    raw, t = series(120)
    table = baseline()
    before = F.featurise_series(raw, t, "checkout-api", table)
    changed = {m: a.copy() for m, a in raw.items()}
    for a in changed.values():
        a[100:] *= 3.0
    after = F.featurise_series(changed, t, "checkout-api", table)
    np.testing.assert_array_equal(before[:100], after[:100])
    assert not np.allclose(before[100:], after[100:])


def test_history_continues_across_files() -> None:
    raw, t = series(200)
    table = baseline()
    whole = F.featurise_series(raw, t, "checkout-api", table)
    head = ({m: a[:120] for m, a in raw.items()}, t[:120])
    tail = F.featurise_series(
        {m: a[120:] for m, a in raw.items()}, t[120:], "checkout-api", table, history=head
    )
    np.testing.assert_allclose(tail, whole[120:])


def test_no_nan_even_for_first_sample() -> None:
    raw, t = series(3)
    out = F.featurise_series(raw, t, "unknown-api", baseline())
    assert np.isfinite(out).all()


def test_values_by_hand() -> None:
    raw, t = series(60)
    out = F.featurise_series(raw, t, "checkout-api", baseline())
    col = {n: i for i, n in enumerate(F.FEATURE_NAMES)}
    last = out[-1]
    assert last[col["mem_ratio"]] == pytest.approx(raw["mem_used_bytes"][-1] / 1e9)
    assert last[col["cpu_mean_5m"]] == pytest.approx(raw["cpu_usage_pct"][-20:].mean())
    assert last[col["p95_ms_max_5m"]] == pytest.approx(raw["http_p95_ms"][-20:].max())
    assert last[col["cpu_diff"]] == pytest.approx(raw["cpu_usage_pct"][-1] - raw["cpu_usage_pct"][-2])
    minutes = (t - t[-1]) / 60_000
    slope = np.polyfit(minutes, raw["cpu_usage_pct"], 1)[0]
    assert last[col["cpu_slope_15m"]] == pytest.approx(slope)
    assert out[0][col["cpu_slope_15m"]] == 0.0  # fewer than 2 samples
    assert out[0][col["cpu_diff"]] == 0.0


def test_baseline_z_and_fallback() -> None:
    table = baseline()
    hours = np.array([5, 5], dtype=np.int64)
    mean, std = table.lookup(["search-api", "never-seen"], hours)
    k = F.BASELINE.index("cpu")
    assert mean[0, k] == table.mean[table.services.index("search-api"), 5, k]
    assert mean[1, k] == table.fleet_mean[5, k]
    assert (std >= F.BaselineTable.STD_FLOOR).all()


def test_baseline_cell_with_one_row_uses_fleet() -> None:
    values = np.array([[1.0, 2.0, 3.0, 4.0], [3.0, 2.0, 3.0, 4.0], [10.0, 2.0, 3.0, 4.0]])
    table = F.BaselineTable.fit(["a", "a", "b"], np.array([0, 0, 0], dtype=np.int64), values)
    assert table.mean[0, 0, 0] == 2.0
    assert table.mean[1, 0, 0] == pytest.approx(14 / 3)  # b has one row -> fleet value


def test_baseline_round_trip() -> None:
    table = baseline()
    back = F.BaselineTable.from_columns(table.to_columns())  # type: ignore[arg-type]
    assert back.services == table.services
    np.testing.assert_array_equal(back.mean, table.mean)
    np.testing.assert_array_equal(back.fleet_std, table.fleet_std)


def golden_values() -> list[list[float]]:
    raw, t = series(70, seed=11)
    return F.featurise_series(raw, t, "checkout-api", baseline())[::7].round(9).tolist()  # type: ignore[no-any-return]


def test_golden_file() -> None:
    """The detection service runs this same check against its own pipeline (FR-MLP-02)."""
    if not GOLDEN.exists():  # pragma: no cover - written once, then committed
        GOLDEN.write_text(json.dumps({"version": F.FEATURE_SET_VERSION, "rows": golden_values()}), "utf-8")
    golden = json.loads(GOLDEN.read_text("utf-8"))
    assert golden["version"] == F.FEATURE_SET_VERSION
    np.testing.assert_allclose(np.array(golden_values()), np.array(golden["rows"]), rtol=1e-9, atol=1e-9)


def test_sample_from_contract_maps_every_metric_of_the_ingest_contract():
    contracts = Path(__file__).resolve().parents[2] / "telemetry-contracts"
    event = json.loads((contracts / "examples" / "raw-event.json").read_text(encoding="utf-8"))
    batch = json.loads((contracts / "schemas" / "telemetry-batch.1.0.json").read_text(encoding="utf-8"))
    contract_names = set(batch["$defs"]["event"]["properties"]["metrics"]["properties"])
    assert {c for c, _ in F.CONTRACT_METRICS} == contract_names
    sample = F.sample_from_contract(event["metrics"])
    assert tuple(sample) == F.RAW_METRICS
    assert sample["http_p95_ms"] == float(event["metrics"]["httpLatencyP95Ms"])
    assert sample["mem_limit_bytes"] == float(event["metrics"]["memoryLimitBytes"])
