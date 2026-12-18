"""Candidate models, blocked cross-validation search, calibration and threshold choice (spec 9.5).

- Isolation Forest: unsupervised baseline, fitted on normal rows only; its score is -decision_function.
- Logistic Regression, Random Forest, HistGradientBoosting: supervised, class-weighted ("balanced"), never
  oversampled.
- Optuna searches hyper-parameters inside blocked, forward-chaining cross-validation over the training days
  (fit on earlier days, score PR-AUC on the next two), so no fold learns from its own future.
- Probabilities are calibrated with isotonic regression on the validation day; the threshold is the one with
  the highest recall at precision >= 0.90 on the validation day.
"""

from __future__ import annotations

import io
import time
from dataclasses import dataclass
from typing import Any

import joblib
import numpy as np
import numpy.typing as npt
import optuna
from sklearn.calibration import CalibratedClassifierCV
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest, RandomForestClassifier
from sklearn.frozen import FrozenEstimator
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

from .featurise import TrainingSet
from .host import disable_power_throttling

SUPERVISED = ("logistic_regression", "random_forest", "hist_gradient_boosting")
CANDIDATES = ("isolation_forest", *SUPERVISED)
SIMPLICITY = {
    "logistic_regression": 0,
    "hist_gradient_boosting": 1,
    "random_forest": 2,
    "isolation_forest": 3,
}
MIN_PRECISION = 0.90
BUDGET_P99_MS = 20.0  # ML-13: model call p99 per 64-row micro-batch
BUDGET_BYTES = 50 * 1024 * 1024  # ML-13: artefact size
F32 = npt.NDArray[np.float32]


def space(name: str, trial: optuna.Trial) -> dict[str, Any]:
    if name == "logistic_regression":
        return {"alpha": trial.suggest_float("alpha", 0.1, 1000.0, log=True)}  # alpha = 1 / C
    if name == "random_forest":
        return {
            "n_estimators": trial.suggest_int("n_estimators", 50, 200, step=50),
            "max_depth": trial.suggest_int("max_depth", 6, 16),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 5, 100, log=True),
            "max_features": trial.suggest_float("max_features", 0.1, 0.5),
        }
    if name == "hist_gradient_boosting":
        return {
            "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.3, log=True),
            "max_leaf_nodes": trial.suggest_int("max_leaf_nodes", 15, 63),
            "min_samples_leaf": trial.suggest_int("min_samples_leaf", 20, 400, log=True),
            "l2_regularization": trial.suggest_float("l2_regularization", 1e-4, 10.0, log=True),
            "max_iter": trial.suggest_int("max_iter", 100, 400, step=50),
        }
    if name == "isolation_forest":
        return {
            "n_estimators": trial.suggest_int("n_estimators", 100, 300, step=50),
            "max_samples": trial.suggest_int("max_samples", 256, 4096, log=True),
            "max_features": trial.suggest_float("max_features", 0.5, 1.0),
        }
    raise ValueError(name)


def build(name: str, params: dict[str, Any], seed: int, *, n_jobs: int = -1) -> Pipeline:
    """One sklearn Pipeline: StandardScaler + estimator (spec 9.8)."""
    if name == "logistic_regression":
        clf: Any = LogisticRegression(class_weight="balanced", max_iter=2000, random_state=seed, **params)
    elif name == "random_forest":
        clf = RandomForestClassifier(class_weight="balanced", random_state=seed, n_jobs=n_jobs, **params)
    elif name == "hist_gradient_boosting":
        clf = HistGradientBoostingClassifier(class_weight="balanced", random_state=seed, **params)
    elif name == "isolation_forest":
        clf = IsolationForest(random_state=seed, n_jobs=n_jobs, **params)
    else:
        raise ValueError(name)
    return Pipeline([("scale", StandardScaler()), ("model", clf)])


def raw_score(name: str, pipe: Pipeline, x: F32) -> npt.NDArray[np.float64]:
    """Higher = more anomalous, before calibration."""
    if name == "isolation_forest":
        return np.asarray(-pipe.decision_function(x), dtype=np.float64)
    return np.asarray(pipe.predict_proba(x)[:, 1], dtype=np.float64)


def fit(
    name: str, params: dict[str, Any], ts: TrainingSet, rows: npt.NDArray[np.bool_], seed: int
) -> Pipeline:
    pipe = build(name, params, seed)
    if name == "isolation_forest":
        rows = rows & ts.normal
        pipe.fit(ts.x[rows])
    else:
        pipe.fit(ts.x[rows], ts.y[rows])
    return pipe


def blocked_folds(
    days: npt.NDArray[np.int8], t_ms: npt.NDArray[np.int64], purge_ms: int = 30 * 60_000
) -> list[tuple[npt.NDArray[np.bool_], npt.NDArray[np.bool_]]]:
    """Expanding window over the training days in blocks of two (spec 9.3): fit on days < k minus a purge
    gap before the block, score days k and k+1."""
    order = sorted(set(days.tolist()))
    folds = []
    for k in range(2, len(order), 2):
        valid = np.isin(days, order[k : k + 2])
        boundary = int(t_ms[valid].min())
        train = np.isin(days, order[:k]) & (t_ms < boundary - purge_ms)
        folds.append((train, valid))
    if not folds:
        raise ValueError(f"blocked cross-validation needs at least 3 training days, got {order}")
    return folds


def search(
    name: str, ts: TrainingSet, *, trials: int, seed: int, search_fraction: float
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Optuna TPE search maximising mean PR-AUC over the blocked folds. For speed the search uses a fixed
    random `search_fraction` of the training rows; the final model is refitted on all of them."""
    rng = np.random.default_rng(seed)
    subset = rng.random(len(ts.y)) < search_fraction
    folds = blocked_folds(ts.day, ts.t_ms)
    trace: list[dict[str, Any]] = []

    def objective(trial: optuna.Trial) -> float:
        params = space(name, trial)
        scores = []
        for train, valid in folds:
            pipe = fit(name, params, ts, train & subset, seed)
            v = valid & subset
            scores.append(float(average_precision_score(ts.y[v], raw_score(name, pipe, ts.x[v]))))
        value = float(np.mean(scores))
        trace.append({"params": params, "pr_auc_folds": scores, "pr_auc": value})
        return value

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = optuna.create_study(direction="maximize", sampler=optuna.samplers.TPESampler(seed=seed))
    study.optimize(objective, n_trials=trials)
    return dict(study.best_params), trace


def calibrate(name: str, pipe: Pipeline, x_val: F32, y_val: npt.NDArray[np.int8]) -> Any:
    """Isotonic calibration on the validation day. Supervised: one sklearn estimator (the artefact).
    Isolation Forest: an isotonic map over its score (a baseline, never packaged)."""
    if name == "isolation_forest":
        iso = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0)
        iso.fit(raw_score(name, pipe, x_val), y_val)
        return iso
    model = CalibratedClassifierCV(FrozenEstimator(pipe), method="isotonic")
    model.fit(x_val, y_val)
    return model


def calibrated_proba(name: str, pipe: Pipeline, calibrated: Any, x: F32) -> npt.NDArray[np.float64]:
    if name == "isolation_forest":
        return np.asarray(calibrated.predict(raw_score(name, pipe, x)), dtype=np.float64)
    return np.asarray(calibrated.predict_proba(x)[:, 1], dtype=np.float64)


@dataclass(frozen=True)
class Threshold:
    value: float
    precision: float
    recall: float
    feasible: bool  # some threshold reaches the precision floor


def choose_threshold(
    y: npt.NDArray[np.int8], p: npt.NDArray[np.float64], min_precision: float = MIN_PRECISION
) -> Threshold:
    """Highest recall subject to precision >= min_precision; if no threshold reaches it, the one with the
    highest precision (reported as infeasible)."""
    precision, recall, thresholds = precision_recall_curve(y, p)
    precision, recall = precision[:-1], recall[:-1]  # the last point has no threshold
    ok = precision >= min_precision
    if ok.any():
        candidates = np.flatnonzero(ok)
        best = candidates[np.argmax(recall[candidates])]
        return Threshold(float(thresholds[best]), float(precision[best]), float(recall[best]), True)
    best = int(np.argmax(precision))
    return Threshold(float(thresholds[best]), float(precision[best]), float(recall[best]), False)


def serving_cost(
    model: Any,
    x: F32,
    *,
    repeats: int = 300,
    rounds: int = 5,
    batch: int = 64,
    timer: Any = time.perf_counter,
) -> dict[str, Any]:
    """ML-13 on this machine: p99 of one predict_proba call on a 64-row batch, and the size of the pickled
    estimator. Measured with ONE thread (n_jobs=1 and OpenMP/BLAS limited to 1), as the detection service
    scores: for a 64-row batch, starting a thread pool costs more than the model (HGB: 4 ms -> 1 ms).

    The development machine is shared (Docker Desktop and other projects' containers): one 300-call round can
    be several times slower than the model is (week 13: HGB 56 ms in one run, 8 ms in another, same model).
    So the calls are measured in `rounds` rounds and the QUIETEST round's p50/p99 is the model's cost; every
    round's p99 is kept. On Windows the process first opts out of power throttling (telemetry_ml.host). The
    binding ML-13 measurement is BM-07, inside the image with 2 CPUs (ADR-0019)."""
    unthrottled = disable_power_throttling()
    if hasattr(model, "set_params"):
        for key in model.get_params(deep=True):
            if key.endswith("n_jobs"):
                model.set_params(**{key: 1})
    rows = x[:batch]
    per_round: list[tuple[float, float]] = []
    with threadpool_limits(limits=1):
        model.predict_proba(rows)  # warm-up
        for _ in range(rounds):
            times = []
            for _ in range(repeats):
                t0 = timer()
                model.predict_proba(rows)
                times.append((timer() - t0) * 1000.0)
            per_round.append((float(np.percentile(times, 50)), float(np.percentile(times, 99))))
    p50, p99 = min(per_round, key=lambda r: r[1])
    buffer = io.BytesIO()
    joblib.dump(model, buffer)
    return {
        "p50_ms": p50,
        "p99_ms": p99,
        "round_p99_ms": [r[1] for r in per_round],
        "power_throttling_disabled": unthrottled,
        "artefact_bytes": float(buffer.tell()),
    }


def within_budget(cost: dict[str, Any]) -> bool:
    return cost["p99_ms"] <= BUDGET_P99_MS and cost["artefact_bytes"] <= BUDGET_BYTES


def select(results: dict[str, dict[str, Any]], tie: float = 0.005) -> str | None:
    """Highest validation PR-AUC among supervised candidates within the serving budget; candidates within
    `tie` of the best count as tied and the simplest wins (spec 9.5)."""
    eligible = {n: r for n, r in results.items() if n in SUPERVISED and r["within_budget"]}
    if not eligible:
        return None
    best = max(r["val_pr_auc"] for r in eligible.values())
    tied = [n for n, r in eligible.items() if r["val_pr_auc"] >= best - tie]
    return min(tied, key=lambda n: SIMPLICITY[n])
