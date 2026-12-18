"""`telemetry_ml train`: features, search, fit, calibrate, threshold, evaluate on validation, select, package
(FR-MLP-01, spec 9.5). The test split is NOT touched here (spec 9.3: test scorings happen at the ML gate)."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from . import models
from .data import Dataset, SplitPlan
from .featurise import fit_baseline, split_features, training_set
from .leakage import audit
from .policies import choose_policy
from .registry import REGISTRY, package
from .steps import evaluate_split, load_split


@dataclass
class TrainConfig:
    seed: int = 42
    plan: SplitPlan = field(default_factory=SplitPlan)
    negative_fraction: float = 0.05
    search_fraction: float = 0.3
    trials: dict[str, int] = field(
        default_factory=lambda: {
            "isolation_forest": 4,
            "logistic_regression": 8,
            "random_forest": 5,
            "hist_gradient_boosting": 10,
        }
    )
    candidates: tuple[str, ...] = models.CANDIDATES
    bootstrap: int = 1000
    semver: str | None = None  # package the winner under this version (None: no packaging)
    registry: Path = REGISTRY


def log(msg: str, t0: float) -> None:
    print(f"[{time.perf_counter() - t0:7.0f} s] {msg}", flush=True)


def train(dataset: Dataset, config: TrainConfig) -> dict[str, Any]:
    t0 = time.perf_counter()
    plan = config.plan
    unseen = plan.choose_unseen(dataset.services)
    seen = [s for s in dataset.services if s not in unseen]
    baseline = fit_baseline(dataset, plan, seen)
    log(f"baseline table: {len(baseline.services)} services", t0)
    ts = training_set(
        dataset, plan, seen, baseline, negative_fraction=config.negative_fraction, seed=config.seed
    )
    log(f"training set: {len(ts.y):,} rows, {int(ts.y.sum()):,} positive", t0)
    val = load_split(dataset, plan, "val", services=seen)
    x_val = split_features(dataset, val, baseline, plan.val_days)
    y_val = val.frame["label"].to_numpy().astype(np.int8)
    fit_rows = ~val.frame["label_excluded"].to_numpy()
    log(f"validation: {len(y_val):,} rows, {len(val.incidents)} incidents", t0)

    results: dict[str, dict[str, Any]] = {}
    fitted: dict[str, Any] = {}
    every = np.ones(len(ts.y), dtype=bool)
    for name in config.candidates:
        params, trace = models.search(
            name, ts, trials=config.trials[name], seed=config.seed, search_fraction=config.search_fraction
        )
        pipe = models.fit(name, params, ts, every, config.seed)
        calibrated = models.calibrate(name, pipe, x_val[fit_rows], y_val[fit_rows])
        p = models.calibrated_proba(name, pipe, calibrated, x_val)
        thr = models.choose_threshold(y_val[fit_rows], p[fit_rows])
        # episode policy (spec 7.3, parameters configurable) chosen on the validation day like the threshold
        choice = choose_policy(val, p, thr.value)
        evaluation = evaluate_split(
            val, p, p >= thr.value, calibrated=True, bootstrap=config.bootstrap, policy=choice.policy
        )
        entry: dict[str, Any] = {
            "params": params,
            "search": trace,
            "threshold": thr.__dict__,
            "episode_policy": {**choice.manifest(), "feasible": choice.feasible, "trace": choice.trace},
            "val": evaluation,
            "val_pr_auc": evaluation["event"]["pr_auc"],
        }
        if name in models.SUPERVISED:
            entry["serving"] = models.serving_cost(calibrated, x_val)
            entry["within_budget"] = models.within_budget(entry["serving"])
        else:
            entry["within_budget"] = False  # a baseline, never packaged
        results[name] = entry
        fitted[name] = calibrated
        log(
            f"{name}: val PR-AUC {entry['val_pr_auc']:.4f}, threshold {thr.value:.4f}, episode policy "
            f"{choice.policy.open_k} of {choice.policy.open_n} (feasible={choice.feasible})",
            t0,
        )

    winner = models.select(results)
    leakage = audit(dataset, plan, ts, seen, unseen, baseline, val, x_val, config.seed)
    log(f"winner: {winner}; leakage audit ok={leakage['ok']}", t0)
    report: dict[str, Any] = {
        "dataset": dataset.manifest["dataset"]["name"],
        "manifest_sha256": dataset.manifest_sha256,
        "seed": config.seed,
        "unseen_services": unseen,
        "training_rows": len(ts.y),
        "training_positives": int(ts.y.sum()),
        "negative_fraction": config.negative_fraction,
        "search_fraction": config.search_fraction,
        "note": "calibration and threshold are fitted on the validation day, so validation metrics are "
        "in-sample for them; the honest numbers come from the single test scoring at the ML gate",
        "candidates": results,
        "winner": winner,
        "leakage": leakage,
    }
    if winner is not None and config.semver is not None:
        out = package(
            fitted[winner],
            baseline,
            semver=config.semver,
            threshold=results[winner]["threshold"]["value"],
            metadata={
                "estimator": winner,
                "params": results[winner]["params"],
                "episodePolicy": {
                    k: results[winner]["episode_policy"][k] for k in ("openK", "openN", "closeN")
                },
                "datasetManifestSha256": dataset.manifest_sha256,
                "seeds": [config.seed],
                "validation": {
                    "event": results[winner]["val"]["event"],
                    "episode": results[winner]["val"]["episode"],
                },
                "serving": results[winner]["serving"],
            },
            root=config.registry,
        )
        report["artefact"] = out.name
    return report
