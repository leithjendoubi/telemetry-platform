"""Model variability over five training seeds (spec 9.6), on the VALIDATION day only (the test set is for the
release candidate, spec 9.3).

Each seed repeats the release candidate's training without the hyper-parameter search (its parameters
are fixed): it draws its own 5 % of the negatives (from a 25 % superset featurised once, so the five draws
cost one featurisation), fits with its own random state, calibrates, chooses the threshold and the episode
policy on the validation day, and is evaluated there. The spread shows how much of a result is luck of
the draw.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import numpy as np

from . import models
from .data import Dataset, SplitPlan
from .featurise import split_features, training_set
from .gate import load_artefact
from .policies import choose_policy
from .registry import REGISTRY
from .steps import evaluate_split, load_split

SEEDS = (42, 43, 44, 45, 46)
SUPERSET = 0.25
NEGATIVES = 0.05


def seed_study(
    dataset: Dataset,
    semver: str,
    *,
    seeds: tuple[int, ...] = SEEDS,
    plan: SplitPlan | None = None,
    registry: Path = REGISTRY,
    bootstrap: int = 0,
) -> dict[str, Any]:
    plan = plan or SplitPlan()
    art = load_artefact(semver, registry)
    estimator, params = art.manifest["estimator"], art.manifest["params"]
    unseen = plan.choose_unseen(dataset.services)
    seen = [s for s in dataset.services if s not in unseen]
    superset = training_set(dataset, plan, seen, art.baseline, negative_fraction=SUPERSET, seed=0)
    val = load_split(dataset, plan, "val", services=seen)
    x_val = split_features(dataset, val, art.baseline, plan.val_days)
    y_val = val.frame["label"].to_numpy().astype(np.int8)
    fit_rows = ~val.frame["label_excluded"].to_numpy()
    runs = []
    for seed in seeds:
        rng = np.random.default_rng(seed)
        rows = (superset.y == 1) | (rng.random(len(superset.y)) < NEGATIVES / SUPERSET)
        pipe = models.fit(estimator, params, superset, rows, seed)
        calibrated = models.calibrate(estimator, pipe, x_val[fit_rows], y_val[fit_rows])
        p = models.calibrated_proba(estimator, pipe, calibrated, x_val)
        thr = models.choose_threshold(y_val[fit_rows], p[fit_rows])
        choice = choose_policy(val, p, thr.value)
        result = evaluate_split(
            val, p, p >= thr.value, calibrated=True, bootstrap=bootstrap, policy=choice.policy
        )
        ev, ep = result["event"], result["episode"]
        runs.append(
            {
                "seed": seed,
                "training_rows": int(rows.sum()),
                "threshold": thr.value,
                "episode_policy": choice.manifest(),
                "pr_auc": ev["pr_auc"],
                "precision": ev["precision"],
                "recall": ev["recall"],
                "f1": ev["f1"],
                "ece": ev["ece"],
                "incident_recall": ep["incident_recall"],
                "lead_time_median_s": ep["lead_time_median_s"],
                "false_alerts_per_100_instance_days": ep["false_alerts_per_100_instance_days"],
            }
        )
    keys = [k for k in runs[0] if isinstance(runs[0][k], float)]
    summary = {
        k: {
            "mean": float(np.mean([r[k] for r in runs])),
            "std": float(np.std([r[k] for r in runs], ddof=1)) if len(runs) > 1 else 0.0,
            "min": float(np.min([r[k] for r in runs])),
            "max": float(np.max([r[k] for r in runs])),
        }
        for k in keys
        if all(r[k] is not None for r in runs)
    }
    return {
        "model": semver,
        "split": "val (seen services)",
        "note": "threshold, calibration and episode policy are fitted on this day: in-sample for them",
        "seeds": list(seeds),
        "runs": runs,
        "summary": summary,
    }
