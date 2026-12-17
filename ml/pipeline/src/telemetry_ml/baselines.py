"""Static-threshold baselines of spec 13.3.

B2: alert on CPU > 80 % for 3 consecutive samples, or memory ratio > 90 %, or p95 latency > 500 ms for 3
samples, or error rate > 2 % for 3 samples. Thresholds fixed once, never tuned on test data.
B2t: the same rule structure with thresholds optimised on the validation day (coordinate ascent on event-level
F1), so that the comparison with the ML model is fair to the baseline.

A rule's per-sample output is used as the prediction; the rule already requires persistence, so its episodes
open on the first firing sample (policy 1 of 1) and close like every detector's after 8 quiet samples
(ADR-0017).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd
from telemetry_features.episodes import EpisodePolicy

RULE_EPISODES = EpisodePolicy(open_k=1, open_n=1, close_n=8)


@dataclass(frozen=True)
class StaticRule:
    cpu_pct: float = 80.0
    mem_ratio: float = 0.90
    p95_ms: float = 500.0
    error_pct: float = 2.0
    consecutive: int = 3

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


B2 = StaticRule()


def _persistent(
    cond: npt.NDArray[np.bool_], same_as_prev: npt.NDArray[np.bool_], k: int
) -> npt.NDArray[np.bool_]:
    """cond held for the current sample and the k-1 previous samples OF THE SAME INSTANCE: the length of the
    current run of True values, restarted at every False and at every new instance, is at least k."""
    breaks = np.cumsum(~cond | ~same_as_prev)
    run = pd.Series(cond.astype(np.int32)).groupby(breaks).cumsum().to_numpy()
    return run >= k


def rule_flags(frame: pd.DataFrame, rule: StaticRule) -> npt.NDArray[np.bool_]:
    """Per-sample output of the rule. `frame` sorted by instance then time."""
    ids = frame["instance_id"].to_numpy()
    same = np.r_[False, ids[1:] == ids[:-1]]
    k = rule.consecutive
    cpu = _persistent(frame["cpu_usage_pct"].to_numpy() > rule.cpu_pct, same, k)
    ratio = frame["mem_used_bytes"].to_numpy() / frame["mem_limit_bytes"].to_numpy()
    mem = ratio > rule.mem_ratio
    lat = _persistent(frame["http_p95_ms"].to_numpy() > rule.p95_ms, same, k)
    err = _persistent(frame["http_error_pct"].to_numpy() > rule.error_pct, same, k)
    return cpu | mem | lat | err


GRID: dict[str, list[float]] = {
    "cpu_pct": [60, 65, 70, 75, 80, 85, 90, 95, 98],
    "mem_ratio": [0.75, 0.8, 0.85, 0.9, 0.93, 0.95, 0.97],
    "p95_ms": [150, 200, 250, 300, 400, 500, 650, 800, 1000],
    "error_pct": [0.5, 1, 1.5, 2, 3, 4, 5, 7],
}


def _f1(y: npt.NDArray[np.int8], pred: npt.NDArray[np.bool_]) -> float:
    tp = int(np.sum(pred & (y == 1)))
    fp = int(np.sum(pred & (y == 0)))
    fn = int(np.sum(~pred & (y == 1)))
    return 2 * tp / (2 * tp + fp + fn) if tp else 0.0


def tune(
    frame: pd.DataFrame, start: StaticRule = B2, rounds: int = 3
) -> tuple[StaticRule, list[dict[str, Any]]]:
    """B2t: coordinate ascent over GRID maximising event-level F1 on `frame` (the validation day; excluded
    rows are ignored). Returns the rule and the search trace."""
    keep = ~frame["label_excluded"].to_numpy()
    y = frame["label"].to_numpy().astype(np.int8)[keep]
    rule = start
    best = _f1(y, rule_flags(frame, rule)[keep])
    trace: list[dict[str, Any]] = [{"rule": rule.as_dict(), "f1": best}]
    for _ in range(rounds):
        improved = False
        for name, values in GRID.items():
            for value in values:
                candidate = replace(rule, **{name: float(value)})  # type: ignore[arg-type]
                f1 = _f1(y, rule_flags(frame, candidate)[keep])
                if f1 > best + 1e-9:
                    rule, best, improved = candidate, f1, True
                    trace.append({"rule": rule.as_dict(), "f1": best})
        if not improved:
            break
    return rule, trace
