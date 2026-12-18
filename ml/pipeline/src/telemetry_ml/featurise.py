"""Feature matrices for training and evaluation, built with the shared feature library (FR-MLP-02).

Features are computed on each instance's FULL series, day by day, with the previous day's last samples as
history, so a window never starts cold at midnight. Split membership (row masks, purge gaps) is applied
afterwards: it decides which rows are learned from or evaluated, never what a window sees, exactly as in
serving.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np
import numpy.typing as npt
import pandas as pd
from telemetry_features import features as tf

from .data import METRICS, TRUTH, Dataset, SplitPlan
from .steps import Split, incident_splits, warmup_mask

History = dict[str, tuple[dict[str, npt.NDArray[np.float64]], npt.NDArray[np.float64]]]
COLUMNS = (*METRICS, *TRUTH, "service_name")


def fit_baseline(dataset: Dataset, plan: SplitPlan, services: Iterable[str]) -> tf.BaselineTable:
    """Hour-of-day baselines from NORMAL training rows of the given services (fit scope: training only)."""
    keep = set(services)
    owners = incident_splits(dataset, plan)
    names: list[npt.NDArray[np.str_]] = []
    hours: list[npt.NDArray[np.int64]] = []
    values: list[npt.NDArray[np.float64]] = []
    for index in plan.train_days:
        frame = dataset.read_day(dataset.days[index], COLUMNS)
        mask = plan.row_mask(frame, "train", dataset.start_ms, owners)
        mask &= frame["service_name"].isin(keep).to_numpy() & (frame["label"].to_numpy() == 0)
        mask &= ~frame["label_excluded"].to_numpy() & (frame["scenario"].fillna("").to_numpy() == "")
        part = frame[mask]
        v = tf.transform({m: part[m].to_numpy(np.float64) for m in tf.RAW_METRICS})
        names.append(part["service_name"].to_numpy(str))
        hours.append(((part["t_ms"].to_numpy() // 3_600_000) % 24).astype(np.int64))
        values.append(np.column_stack([v[m] for m in tf.BASELINE]))
    return tf.BaselineTable.fit(list(np.concatenate(names)), np.concatenate(hours), np.vstack(values))


def featurise_frame(
    frame: pd.DataFrame, baseline: tf.BaselineTable, history: History | None = None
) -> tuple[npt.NDArray[np.float32], History]:
    """Features of every row of `frame` (sorted by instance then time) and the tails to continue with."""
    ids = frame["instance_id"].to_numpy()
    starts = np.flatnonzero(np.r_[True, ids[1:] != ids[:-1]])
    ends = np.r_[starts[1:], len(ids)]
    raw_all = {m: frame[m].to_numpy(np.float64) for m in tf.RAW_METRICS}
    t_all = frame["t_ms"].to_numpy().astype(np.float64)
    services = frame["service_name"].to_numpy()
    out = np.empty((len(frame), len(tf.FEATURE_NAMES)), dtype=np.float32)
    tails: History = {}
    for lo, hi in zip(starts, ends, strict=True):
        instance = str(ids[lo])
        raw = {m: a[lo:hi] for m, a in raw_all.items()}
        t = t_all[lo:hi]
        past = None if history is None else history.get(instance)
        out[lo:hi] = tf.featurise_series(raw, t, str(services[lo]), baseline, past)
        if past is not None:
            raw = {m: np.concatenate([past[0][m], a]) for m, a in raw.items()}
            t = np.concatenate([past[1], t])
        tails[instance] = ({m: a[-(tf.WINDOW - 1) :] for m, a in raw.items()}, t[-(tf.WINDOW - 1) :])
    return out, tails


@dataclass
class TrainingSet:
    x: npt.NDArray[np.float32]
    y: npt.NDArray[np.int8]
    day: npt.NDArray[np.int8]  # 0-based day index: the blocks of blocked cross-validation
    t_ms: npt.NDArray[np.int64]  # event time: purge gaps between folds
    normal: npt.NDArray[np.bool_]  # label 0 and no incident or confounder scenario (Isolation Forest)
    negative_fraction: float
    scenario: npt.NDArray[np.str_]  # S1..S7, B1..B3 or "" per row (LOFTO folds, week 13)


def training_set(
    dataset: Dataset,
    plan: SplitPlan,
    services: Iterable[str],
    baseline: tf.BaselineTable,
    *,
    negative_fraction: float,
    seed: int,
) -> TrainingSet:
    """Every positive training row and a random `negative_fraction` of the negatives (memory: the full
    training split is about 10 M rows). Excluded rows (grace zones, recovery buffers) and the warm-up of
    the first day are dropped. Class weights correct for the sampling inside the models."""
    keep = set(services)
    owners = incident_splits(dataset, plan)
    rng = np.random.default_rng(seed)
    history: History | None = None
    xs, ys, days, times, normals, scenarios = [], [], [], [], [], []
    for index in plan.train_days:
        frame = dataset.read_day(dataset.days[index], COLUMNS)
        frame = frame[frame["service_name"].isin(keep).to_numpy()].reset_index(drop=True)
        x, history = featurise_frame(frame, baseline, history)
        y = frame["label"].to_numpy().astype(np.int8)
        mask = plan.row_mask(frame, "train", dataset.start_ms, owners) & ~frame["label_excluded"].to_numpy()
        if index == min(plan.train_days):
            mask &= ~warmup_mask(frame, tf.WINDOW)
        mask &= (y == 1) | (rng.random(len(y)) < negative_fraction)
        xs.append(x[mask])
        ys.append(y[mask])
        days.append(np.full(int(mask.sum()), index, dtype=np.int8))
        times.append(frame["t_ms"].to_numpy()[mask])
        scenario = frame["scenario"].fillna("").to_numpy(str)[mask]
        normals.append((y[mask] == 0) & (scenario == ""))
        scenarios.append(scenario)
    x_all, y_all = np.vstack(xs), np.concatenate(ys)
    return TrainingSet(
        x_all,
        y_all,
        np.concatenate(days),
        np.concatenate(times),
        np.concatenate(normals),
        negative_fraction,
        np.concatenate(scenarios),
    )


def split_features(
    dataset: Dataset, split: Split, baseline: tf.BaselineTable, days: Iterable[int]
) -> npt.NDArray[np.float32]:
    """Features for the rows of an evaluation split (val or test), with history from the day before."""
    first = min(days)
    history: History | None = None
    if first > 0:
        before = dataset.read_day(dataset.days[first - 1], COLUMNS)
        before = before[before["instance_id"].isin(set(split.frame["instance_id"].unique()))]
        _, history = featurise_frame(before.reset_index(drop=True), baseline)
    x, _ = featurise_frame(split.frame, baseline, history)
    return x
