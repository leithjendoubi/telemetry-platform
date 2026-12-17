"""Feature set v1 (spec 9.4): 62 features from a per-instance rolling window of at most 60 samples.

ONE function, `compute`, turns a batch of windows into feature rows. Training builds the windows of a
whole series with a sliding view (`featurise_series`); the detection service builds one window per incoming
sample from its in-memory InstanceHealthWindow. Both end in `compute`, and tests check that the two ways of
building windows give the same numbers (FR-MLP-02).

Windows are right-aligned: column -1 is the current sample, missing older samples are NaN. Rolling features
use only past and current samples (causality, spec 9.3).

Groups (count):
- instantaneous (12): 11 transformed metrics (memory ratio replaces the two memory fields; rates in log1p)
  plus the log1p of total network traffic;
- short-window statistics (32): mean, std, min, max over the last 20 samples (5 min) of 8 key metrics;
- trends (6): OLS slope per minute over the window (60 samples, 15 min);
- cross-metric ratios (4); baseline deviation (4): z-score against the service's hour-of-day baseline;
- first differences (4).
"""

from __future__ import annotations

import warnings
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import numpy as np
import numpy.typing as npt

FEATURE_SET_VERSION = "v1"
WINDOW = 60
SHORT = 20
F64 = npt.NDArray[np.float64]

RAW_METRICS = (
    "cpu_usage_pct",
    "mem_used_bytes",
    "mem_limit_bytes",
    "net_rx_bps",
    "net_tx_bps",
    "disk_read_bps",
    "disk_write_bps",
    "active_threads",
    "http_rps",
    "http_error_pct",
    "http_p95_ms",
    "gc_pause_ms_min",
)
# (name in the ingest contract's metrics object, name in RAW_METRICS); the simulator writes the same values
# under both names (fleet_sim.model.METRICS), so a live event and a dataset row give the same features.
CONTRACT_METRICS: tuple[tuple[str, str], ...] = (
    ("cpuUsagePercent", "cpu_usage_pct"),
    ("memoryUsedBytes", "mem_used_bytes"),
    ("memoryLimitBytes", "mem_limit_bytes"),
    ("networkRxBytesPerSec", "net_rx_bps"),
    ("networkTxBytesPerSec", "net_tx_bps"),
    ("diskReadBytesPerSec", "disk_read_bps"),
    ("diskWriteBytesPerSec", "disk_write_bps"),
    ("activeThreadCount", "active_threads"),
    ("httpRequestsPerSec", "http_rps"),
    ("httpErrorRatePercent", "http_error_pct"),
    ("httpLatencyP95Ms", "http_p95_ms"),
    ("gcPauseMsPerMin", "gc_pause_ms_min"),
)
INSTANT = (
    "cpu",
    "mem_ratio",
    "net_rx_log",
    "net_tx_log",
    "disk_read_log",
    "disk_write_log",
    "threads",
    "rps_log",
    "error_pct",
    "p95_ms",
    "gc_ms",
    "net_total_log",
)
KEY = ("cpu", "mem_ratio", "threads", "rps_log", "error_pct", "p95_ms", "gc_ms", "net_total_log")
TREND = ("cpu", "mem_ratio", "threads", "error_pct", "p95_ms", "gc_ms")
BASELINE = ("cpu", "rps_log", "p95_ms", "mem_ratio")
DIFF = ("cpu", "p95_ms", "threads", "mem_ratio")

FEATURE_NAMES: tuple[str, ...] = (
    *INSTANT,
    *(f"{m}_{s}_5m" for m in KEY for s in ("mean", "std", "min", "max")),
    *(f"{m}_slope_15m" for m in TREND),
    "cpu_per_request",
    "latency_per_cpu",
    "threads_per_request",
    "error_x_latency",
    *(f"{m}_baseline_z" for m in BASELINE),
    *(f"{m}_diff" for m in DIFF),
)
assert len(FEATURE_NAMES) == 62  # noqa: S101 - spec 9.4 fixes the count
assert tuple(r for _, r in CONTRACT_METRICS) == RAW_METRICS  # noqa: S101


def transform(raw: dict[str, F64]) -> dict[str, F64]:
    """Element-wise derived values (any array shape)."""
    return {
        "cpu": raw["cpu_usage_pct"],
        "mem_ratio": raw["mem_used_bytes"] / raw["mem_limit_bytes"],
        "net_rx_log": np.log1p(raw["net_rx_bps"]),
        "net_tx_log": np.log1p(raw["net_tx_bps"]),
        "disk_read_log": np.log1p(raw["disk_read_bps"]),
        "disk_write_log": np.log1p(raw["disk_write_bps"]),
        "threads": raw["active_threads"],
        "rps_log": np.log1p(raw["http_rps"]),
        "error_pct": raw["http_error_pct"],
        "p95_ms": raw["http_p95_ms"],
        "gc_ms": raw["gc_pause_ms_min"],
        "net_total_log": np.log1p(raw["net_rx_bps"] + raw["net_tx_bps"]),
        "rps": raw["http_rps"],
    }


@dataclass(frozen=True)
class BaselineTable:
    """Per-service, hour-of-day mean and standard deviation of the BASELINE values, fitted on training
    data only (spec 9.3 fit scope) and shipped in the model artefact. Unknown services use the fleet-wide
    hour row."""

    services: tuple[str, ...]
    mean: F64  # (services, 24, 4)
    std: F64
    fleet_mean: F64  # (24, 4)
    fleet_std: F64

    STD_FLOOR = 1e-3

    @staticmethod
    def fit(services: Sequence[str], hours: npt.NDArray[np.int64], values: F64) -> BaselineTable:
        """`values`: (rows, 4) BASELINE values of NORMAL training rows, with their service and UTC hour."""
        names = tuple(sorted(set(services)))
        index = {s: i for i, s in enumerate(names)}
        svc = np.array([index[s] for s in services])
        mean = np.zeros((len(names), 24, len(BASELINE)))
        std = np.ones_like(mean)
        fleet_mean = np.zeros((24, len(BASELINE)))
        fleet_std = np.ones_like(fleet_mean)
        for h in range(24):
            at_hour = hours == h
            if at_hour.any():
                fleet_mean[h] = values[at_hour].mean(axis=0)
                fleet_std[h] = values[at_hour].std(axis=0)
            for i in range(len(names)):
                cell = at_hour & (svc == i)
                if cell.sum() >= 2:
                    mean[i, h] = values[cell].mean(axis=0)
                    std[i, h] = values[cell].std(axis=0)
                else:
                    mean[i, h], std[i, h] = fleet_mean[h], fleet_std[h]
        return BaselineTable(names, mean, std, fleet_mean, fleet_std)

    def lookup(self, services: Sequence[str], hours: npt.NDArray[np.int64]) -> tuple[F64, F64]:
        index = {s: i for i, s in enumerate(self.services)}
        mean = np.empty((len(services), len(BASELINE)))
        std = np.empty_like(mean)
        for row, (s, h) in enumerate(zip(services, hours, strict=True)):
            i = index.get(s)
            if i is None:
                mean[row], std[row] = self.fleet_mean[h], self.fleet_std[h]
            else:
                mean[row], std[row] = self.mean[i, h], self.std[i, h]
        return mean, np.maximum(std, self.STD_FLOOR)

    def to_columns(self) -> dict[str, list[object]]:
        """Long format (service, hour, metric, mean, std); service "*" is the fleet-wide row."""
        cols: dict[str, list[object]] = {"service": [], "hour": [], "metric": [], "mean": [], "std": []}
        rows = [(s, self.mean[i], self.std[i]) for i, s in enumerate(self.services)]
        rows.append(("*", self.fleet_mean, self.fleet_std))
        for service, mean, std in rows:
            for h in range(24):
                for k, metric in enumerate(BASELINE):
                    cols["service"].append(service)
                    cols["hour"].append(h)
                    cols["metric"].append(metric)
                    cols["mean"].append(float(mean[h, k]))
                    cols["std"].append(float(std[h, k]))
        return cols

    @staticmethod
    def from_columns(cols: dict[str, Sequence[object]]) -> BaselineTable:
        services = sorted({str(s) for s in cols["service"]} - {"*"})
        index = {s: i for i, s in enumerate(services)}
        mean = np.zeros((len(services), 24, len(BASELINE)))
        std = np.ones_like(mean)
        fleet_mean = np.zeros((24, len(BASELINE)))
        fleet_std = np.ones_like(fleet_mean)
        k_of = {m: k for k, m in enumerate(BASELINE)}
        rows = zip(cols["service"], cols["hour"], cols["metric"], cols["mean"], cols["std"], strict=True)
        for s, h, m, mu, sd in rows:
            k, hour = k_of[str(m)], int(str(h))
            if s == "*":
                fleet_mean[hour, k], fleet_std[hour, k] = float(str(mu)), float(str(sd))
            else:
                i = index[str(s)]
                mean[i, hour, k], std[i, hour, k] = float(str(mu)), float(str(sd))
        return BaselineTable(tuple(services), mean, std, fleet_mean, fleet_std)


def _slope_per_minute(times_ms: F64, y: F64) -> F64:
    """OLS slope of y against time in minutes, per row, over the non-missing samples; 0 with fewer than 2."""
    x = (times_ms - times_ms[:, -1:]) / 60_000.0
    valid = ~np.isnan(y) & ~np.isnan(x)
    n = valid.sum(axis=1)
    xv = np.where(valid, x, 0.0)
    yv = np.where(valid, y, 0.0)
    safe_n = np.maximum(n, 1)
    xm = xv.sum(axis=1) / safe_n
    ym = yv.sum(axis=1) / safe_n
    dx = np.where(valid, x - xm[:, None], 0.0)
    dy = np.where(valid, y - ym[:, None], 0.0)
    den = (dx * dx).sum(axis=1)
    num = (dx * dy).sum(axis=1)
    out = np.zeros(len(y))
    ok = (n >= 2) & (den > 0)
    out[ok] = num[ok] / den[ok]
    return out


def compute(windows: dict[str, F64], times_ms: F64, services: Sequence[str], baseline: BaselineTable) -> F64:
    """Feature rows (n, 62) for n right-aligned windows: `windows[metric]` and `times_ms` are (n, W) arrays of
    the RAW_METRICS, NaN where no sample exists; `services` are the rows' service names."""
    v = transform(windows)
    cur = {k: a[:, -1] for k, a in v.items()}
    cols: list[F64] = [cur[m] for m in INSTANT]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)  # all-NaN slices cannot happen: column -1 exists
        for m in KEY:
            short = v[m][:, -SHORT:]
            cols += [f(short, axis=1) for f in (np.nanmean, np.nanstd, np.nanmin, np.nanmax)]
    cols += [_slope_per_minute(times_ms, v[m]) for m in TREND]
    cols += [
        cur["cpu"] / (cur["rps"] + 1.0),
        cur["p95_ms"] / (cur["cpu"] + 1.0),
        cur["threads"] / (cur["rps"] + 1.0),
        cur["error_pct"] * cur["p95_ms"] / 1000.0,
    ]
    hours = ((times_ms[:, -1] // 3_600_000) % 24).astype(np.int64)
    mean, std = baseline.lookup(services, hours)
    cols += [(cur[m] - mean[:, k]) / std[:, k] for k, m in enumerate(BASELINE)]
    for m in DIFF:
        prev = v[m][:, -2] if v[m].shape[1] >= 2 else np.full(len(times_ms), np.nan)
        diff = cur[m] - prev
        cols.append(np.where(np.isnan(diff), 0.0, diff))
    return np.column_stack(cols)


def featurise_series(
    raw: dict[str, F64],
    times_ms: F64,
    service: str,
    baseline: BaselineTable,
    history: tuple[dict[str, F64], F64] | None = None,
) -> F64:
    """Features of every sample of ONE instance's time-ordered series (offline). `history`: the samples just
    before the series (e.g. the previous day's tail) so that windows continue across a file boundary."""
    pad = WINDOW - 1
    empty = ({m: np.empty(0) for m in RAW_METRICS}, np.empty(0))
    hist_raw, hist_t = history if history is not None else empty
    hist_t = hist_t[-pad:]

    def padded(a: F64, h: F64) -> F64:
        h = h[-pad:]
        return np.concatenate([np.full(pad - len(h), np.nan), h, a.astype(np.float64)])

    windows = {
        m: np.lib.stride_tricks.sliding_window_view(padded(raw[m], hist_raw[m]), WINDOW) for m in RAW_METRICS
    }
    t = np.lib.stride_tricks.sliding_window_view(padded(times_ms, hist_t), WINDOW)
    return compute(windows, t, [service] * len(times_ms), baseline)


def sample_from_contract(metrics: Mapping[str, float]) -> dict[str, float]:
    """The RAW_METRICS of one event's `metrics` object (ingest contract names) as floats."""
    return {raw: float(metrics[contract]) for contract, raw in CONTRACT_METRICS}


def window_from_samples(
    samples: Sequence[dict[str, float]], times_ms: Sequence[float]
) -> tuple[dict[str, F64], F64]:
    """One right-aligned (1, WINDOW) window from the last samples of an instance (online)."""
    last = list(samples)[-WINDOW:]
    t = list(times_ms)[-WINDOW:]
    pad = WINDOW - len(last)
    windows = {
        m: np.array([[np.nan] * pad + [float(s[m]) for s in last]], dtype=np.float64) for m in RAW_METRICS
    }
    return windows, np.array([[np.nan] * pad + [float(x) for x in t]], dtype=np.float64)


def stack(windows: Sequence[tuple[dict[str, F64], F64]]) -> tuple[dict[str, F64], F64]:
    """Several (1, W) windows into one (n, W) batch (micro-batching, FR-DET-02)."""
    return (
        {m: np.vstack([w[0][m] for w in windows]) for m in RAW_METRICS},
        np.vstack([w[1] for w in windows]),
    )
