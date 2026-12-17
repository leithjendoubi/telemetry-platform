"""Pipeline steps shared by the command line: loading a split, evaluating a detector on it."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd

from .data import DAY_MS, METRICS, TRUTH, Dataset, Incident, SplitPlan
from .evaluation import evaluate, incidents_for


@dataclass
class Split:
    name: str
    frame: pd.DataFrame  # sorted by instance then time
    incidents: list[Incident]  # owned by the split, restricted to its instances and onset range


def incident_splits(dataset: Dataset, plan: SplitPlan) -> dict[str, str]:
    return {inc.incident_id: plan.incident_split(inc, dataset.start_ms) for inc in dataset.incidents}


def load_split(
    dataset: Dataset,
    plan: SplitPlan,
    name: str,
    *,
    services: Iterable[str] | None = None,
    columns: Iterable[str] = (*METRICS, *TRUTH, "service_name"),
) -> Split:
    """All rows of split `name` (optionally only `services`), with the incidents to evaluate on it: owned by
    the split, with an instance in `services`, and whose onset lies inside the split's rows (not in a purge
    gap)."""
    owners = incident_splits(dataset, plan)
    days = {"train": plan.train_days, "val": plan.val_days, "test": plan.test_days}[name]
    keep = None if services is None else set(services)
    parts = []
    for index in days:
        frame = dataset.read_day(dataset.days[index], columns)
        mask = plan.row_mask(frame, name, dataset.start_ms, owners)
        if keep is not None:
            mask &= frame["service_name"].isin(keep).to_numpy()
        parts.append(frame[mask])
    frame = pd.concat(parts, ignore_index=True).sort_values(["instance_id", "t_ms"], kind="stable")
    frame = frame.reset_index(drop=True)
    instances = set(frame["instance_id"].unique())
    lo = dataset.start_ms + min(days) * DAY_MS
    hi = dataset.start_ms + (max(days) + 1) * DAY_MS - plan.purge_minutes * 60_000
    owned = incidents_for(dataset.incidents, name, owners, instances)
    if name == "train":
        lo = min(lo, min((inc.onset_ms for inc in owned), default=lo))
    in_range = [inc for inc in owned if lo <= inc.onset_ms < hi]
    return Split(name, frame, in_range)


def warmup_mask(frame: pd.DataFrame, samples: int = 20) -> npt.NDArray[np.bool_]:
    """FR-DET-09 offline: the first `samples` rows of every instance in the frame (a cold window)."""
    ids = frame["instance_id"].to_numpy()
    starts = np.r_[True, ids[1:] != ids[:-1]]
    group = np.cumsum(starts)
    position = np.arange(len(ids)) - np.flatnonzero(starts)[group - 1]
    return position < samples


def evaluate_split(
    split: Split,
    score: npt.NDArray[np.floating],
    pred: npt.NDArray[np.bool_],
    *,
    calibrated: bool,
    **kwargs: Any,
) -> dict[str, Any]:
    result = evaluate(
        split.frame,
        score,
        pred,
        split.incidents,
        calibrated=calibrated,
        warmup=warmup_mask(split.frame),
        **kwargs,
    )
    result["split"] = split.name
    result["rows"] = len(split.frame)
    result["instances"] = int(split.frame["instance_id"].nunique())
    return result
