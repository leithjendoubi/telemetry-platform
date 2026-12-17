"""Leakage audit (spec 9.3, week 10): the rules of the split checked on the data actually used.

Each check returns {"ok": bool, ...details}. The report is written next to the training report.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from telemetry_features import features as tf

from .data import TRUTH, Dataset, SplitPlan
from .featurise import TrainingSet
from .steps import Split, incident_splits


def check_truth_not_in_features() -> dict[str, Any]:
    banned = {*TRUTH, "event_id", "instance_id", "service_name", "event_time"}
    found = [n for n in tf.FEATURE_NAMES if any(b in n for b in banned)]
    return {"ok": not found, "found": found}


def check_split_times(dataset: Dataset, plan: SplitPlan, ts: TrainingSet, val: Split) -> dict[str, Any]:
    """Training rows end at least the purge gap before the validation day starts; validation rows lie in
    the validation day."""
    val_start = dataset.start_ms + min(plan.val_days) * 86_400_000
    gap_min = (val_start - int(ts.t_ms.max())) / 60_000
    v = val.frame["t_ms"].to_numpy()
    return {
        "ok": gap_min >= plan.purge_minutes and int(v.min()) >= val_start,
        "last_training_row_to_val_start_min": round(gap_min, 2),
        "purge_minutes": plan.purge_minutes,
    }


def check_incident_ownership(dataset: Dataset, plan: SplitPlan, val: Split) -> dict[str, Any]:
    """No validation row belongs to an incident owned by the training split."""
    owners = incident_splits(dataset, plan)
    ids = val.frame["incident_id"].fillna("").to_numpy()
    leaked = sorted({i for i in ids if i and owners.get(i) == "train"})
    val_start = dataset.start_ms + min(plan.val_days) * 86_400_000
    train_owned = [inc for inc in dataset.incidents if owners[inc.incident_id] == "train"]
    straddling = sum(1 for inc in train_owned if inc.recovery_ms >= val_start)
    return {"ok": not leaked, "train_incidents_in_val_rows": leaked, "train_incidents_straddling": straddling}


def check_unseen(train_services: list[str], unseen: list[str], val: Split) -> dict[str, Any]:
    in_train = sorted(set(train_services) & set(unseen))
    in_val = sorted(set(val.frame["service_name"].unique()) & set(unseen))
    return {"ok": not in_train and not in_val, "unseen": unseen, "in_training": in_train, "in_val": in_val}


def check_baseline_scope(baseline: tf.BaselineTable, unseen: list[str]) -> dict[str, Any]:
    leaked = sorted(set(baseline.services) & set(unseen))
    return {"ok": not leaked, "services_in_table": len(baseline.services), "unseen_in_table": leaked}


def single_feature_auc(x: npt.NDArray[np.float32], y: npt.NDArray[np.int8], top: int = 8) -> dict[str, Any]:
    """ROC AUC of every feature alone on the validation day (direction-free). A feature that separates the
    classes almost perfectly on its own is a leakage suspect and is named."""
    aucs = {}
    for j, name in enumerate(tf.FEATURE_NAMES):
        a = float(roc_auc_score(y, x[:, j]))
        aucs[name] = max(a, 1.0 - a)
    ranked = sorted(aucs.items(), key=lambda kv: -kv[1])
    suspects = [n for n, a in ranked if a > 0.995]
    return {"ok": not suspects, "suspects_auc_gt_0_995": suspects, "top": dict(ranked[:top])}


def shuffled_label_control(
    ts: TrainingSet, x_val: npt.NDArray[np.float32], y_val: npt.NDArray[np.int8], seed: int
) -> dict[str, Any]:
    """A model trained on permuted labels must learn nothing usable: its PR-AUC stays far from what the real
    candidates reach. It is not exactly the prevalence, because anomalous rows are outliers in many
    directions and any linear score ranks some of them high; the bound is prevalence + a quarter of the gap
    to 1."""
    rng = np.random.default_rng(seed)
    sample = rng.random(len(ts.y)) < 0.25
    pipe = make_pipeline(StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=500))
    pipe.fit(ts.x[sample], rng.permutation(ts.y[sample]))
    pr_auc = float(average_precision_score(y_val, pipe.predict_proba(x_val)[:, 1]))
    prevalence = float(y_val.mean())
    bound = prevalence + 0.25 * (1.0 - prevalence)
    return {"ok": pr_auc < bound, "pr_auc": pr_auc, "prevalence": prevalence, "bound": bound}


def check_causality_on_data(frame: pd.DataFrame, baseline: tf.BaselineTable) -> dict[str, Any]:
    """The unit test, repeated on one real instance: perturbing the second half leaves the first half's
    features identical."""
    first = frame["instance_id"].iloc[0]
    one = frame[frame["instance_id"] == first]
    raw = {m: one[m].to_numpy(np.float64) for m in tf.RAW_METRICS}
    t = one["t_ms"].to_numpy().astype(np.float64)
    service = str(one["service_name"].iloc[0])
    half = len(t) // 2
    before = tf.featurise_series(raw, t, service, baseline)
    after = tf.featurise_series(
        {m: np.r_[a[:half], a[half:] * 2.5] for m, a in raw.items()}, t, service, baseline
    )
    return {"ok": bool(np.array_equal(before[:half], after[:half])), "instance": str(first), "rows": len(t)}


def audit(
    dataset: Dataset,
    plan: SplitPlan,
    ts: TrainingSet,
    train_services: list[str],
    unseen: list[str],
    baseline: tf.BaselineTable,
    val: Split,
    x_val: npt.NDArray[np.float32],
    seed: int,
) -> dict[str, Any]:
    keep = ~val.frame["label_excluded"].to_numpy()
    y_val = val.frame["label"].to_numpy().astype(np.int8)
    checks = {
        "truth_not_in_features": check_truth_not_in_features(),
        "split_times": check_split_times(dataset, plan, ts, val),
        "incident_ownership": check_incident_ownership(dataset, plan, val),
        "unseen_services": check_unseen(train_services, unseen, val),
        "baseline_fit_scope": check_baseline_scope(baseline, unseen),
        "causality_on_data": check_causality_on_data(val.frame, baseline),
        "single_feature_auc": single_feature_auc(x_val[keep], y_val[keep]),
        "shuffled_label_control": shuffled_label_control(ts, x_val[keep], y_val[keep], seed),
    }
    return {"ok": all(c["ok"] for c in checks.values()), "checks": checks}
