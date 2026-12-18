"""ML gate (spec 9.7 targets ML-01..13, 9.9 "Verify", 16.2 week 13): the single test scoring of a release
candidate.

    ml\\pipeline\\.venv\\Scripts\\python -m telemetry_ml gate --version 1.0.0-rc.2 --confirm-test-scoring

One run = one test scoring (spec 9.3: at most 3 in total, every one logged in ml/tracking/test-scorings.jsonl
and disclosed). It scores, on the test days, with the registered artefact exactly as served (threshold and
episode policy of its manifest, nothing refitted):
- the seen services: ML-01..10, ML-12 (event and episode level, bootstrap intervals over incidents and
  over instances for the false-alert rate), and B2 / B2t on the same rows for ML-10 (paired per incident,
  Wilcoxon);
- the unseen services (never in training, spec 9.3): ML-11 F1;
- LOFTO (spec 9.3): per fault type, the same estimator and parameters trained without that scenario,
  calibrated and thresholded on the validation day without it, evaluated on the test rows of that scenario
  plus normal rows; mean F1 reported (ML-11, no gate).
ML-13 comes from the manifest (serving cost measured at training) and the artefact's size.

The artefact's status is NOT changed: spec 9.9 "Verify" ends with the supervisor's sign-off, so the gate
result is recorded in the manifest as `gate` and the status stays STAGED until a person marks it VERIFIED.
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import numpy.typing as npt
import pyarrow.parquet as pq
from scipy.stats import wilcoxon
from telemetry_features import features as tf
from telemetry_features.episodes import Episode, EpisodePolicy

from . import models
from .baselines import B2, RULE_EPISODES, StaticRule, rule_flags
from .data import Dataset, Incident, SplitPlan
from .evaluation import BUFFER_MS, episodes_by_instance, event_metrics
from .featurise import split_features, training_set
from .registry import MODEL_NAME, REGISTRY, sha256
from .steps import Split, evaluate_split, load_split, warmup_mask

MAX_TEST_SCORINGS = 3
SCENARIOS = ("S1", "S2", "S3", "S4", "S5", "S6", "S7")


@dataclass
class Artefact:
    folder: Path
    manifest: dict[str, Any]
    model: Any
    baseline: tf.BaselineTable
    policy: EpisodePolicy

    @property
    def threshold(self) -> float:
        return float(self.manifest["threshold"])


def load_artefact(semver: str, registry: Path = REGISTRY) -> Artefact:
    """The registered artefact, checked like the detection service checks it (hashes before unpickling)."""
    folder = registry / MODEL_NAME / semver
    manifest = json.loads((folder / "manifest.json").read_text("utf-8"))
    for name, expected in manifest["files"].items():
        if sha256(folder / name) != expected:
            raise ValueError(f"{folder / name}: SHA-256 differs from the manifest")
    if manifest.get("featureNames") != list(tf.FEATURE_NAMES):
        raise ValueError("feature names differ from the installed telemetry-features")
    policy = manifest.get("episodePolicy") or {"openK": 3, "openN": 5, "closeN": 8}
    return Artefact(
        folder,
        manifest,
        joblib.load(folder / "pipeline.joblib"),
        tf.BaselineTable.from_columns(pq.read_table(folder / "baseline_table.parquet").to_pydict()),
        EpisodePolicy(policy["openK"], policy["openN"], policy["closeN"]),
    )


# ---------------------------------------------------------------- false alerts per instance (bootstrap)


def false_alerts_by_instance(episodes: dict[str, list[Episode]], incidents: list[Incident]) -> dict[str, int]:
    """Same rule as evaluation.episode_metrics, counted per instance."""
    spans: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for inc in incidents:
        for w in inc.windows:
            spans[w.instance_id].append((w.onset_ms, w.recovery_ms + BUFFER_MS))
    out = {}
    for instance, eps in episodes.items():
        count = 0
        for ep in eps:
            closes = ep.close_ms if ep.close_ms is not None else np.iinfo(np.int64).max
            if not any(ep.open_ms <= hi and closes >= lo for lo, hi in spans.get(instance, [])):
                count += 1
        out[instance] = count
    return out


def false_alert_interval(
    split: Split, pred: npt.NDArray[np.bool_], prob: npt.NDArray[np.floating], policy: EpisodePolicy, n: int
) -> list[float | None]:
    """95 % bootstrap interval of false alerts per 100 instance-days, resampling instances."""
    warm = warmup_mask(split.frame)
    eps = episodes_by_instance(split.frame, pred & ~warm, np.where(warm, 0.0, prob), policy)
    counts = false_alerts_by_instance(eps, split.incidents)
    span = split.frame.groupby("instance_id")["t_ms"].agg(["min", "max"])
    days = ((span["max"] - span["min"] + 15_000) / 86_400_000).reindex(list(counts)).to_numpy()
    fa = np.array(list(counts.values()), dtype=float)
    if n <= 0 or len(fa) == 0:
        return [None, None]
    rng = np.random.default_rng(42)
    rates = []
    for _ in range(n):
        idx = rng.integers(0, len(fa), len(fa))
        rates.append(100 * fa[idx].sum() / days[idx].sum())
    return [float(np.percentile(rates, 2.5)), float(np.percentile(rates, 97.5))]


# ---------------------------------------------------------------- comparison with B2 (ML-10)


def paired_leads(model: list[dict[str, Any]], rule: list[dict[str, Any]]) -> dict[str, Any]:
    """Per incident that has a failure time: lead time in seconds, 0 when missed (spec 9.6 'paired per
    incident'). Wilcoxon signed-rank test that the model's leads are larger."""
    rule_by_id = {o["incident_id"]: o for o in rule}
    a, b = [], []
    for o in model:
        r = rule_by_id.get(o["incident_id"])
        if r is None or o["self_healing"]:
            continue
        a.append(o["lead_time_s"] or 0.0)
        b.append(r["lead_time_s"] or 0.0)
    diff = np.array(a) - np.array(b)
    result: dict[str, Any] = {
        "incidents": len(diff),
        "median_difference_s": float(np.median(diff)) if len(diff) else None,
    }
    if len(diff) and np.any(diff != 0):
        test = wilcoxon(diff, alternative="greater")
        result["wilcoxon_p"] = float(test.pvalue)
    else:
        result["wilcoxon_p"] = None
    return result


def versus_rule(model_eval: dict[str, Any], rule_eval: dict[str, Any]) -> dict[str, Any]:
    m, r = model_eval["episode"], rule_eval["episode"]
    fa_m, fa_r = m["false_alerts_per_100_instance_days"], r["false_alerts_per_100_instance_days"]
    lead_m, lead_r = m["lead_time_median_s"], r["lead_time_median_s"]
    return {
        "false_alert_reduction": (1 - fa_m / fa_r) if fa_r else None,
        "incident_recall_model": m["incident_recall"],
        "incident_recall_rule": r["incident_recall"],
        "lead_median_gain_s": (lead_m - lead_r) if lead_m is not None and lead_r is not None else None,
        "paired": paired_leads(model_eval["outcomes"], rule_eval["outcomes"]),
    }


# ---------------------------------------------------------------- targets


def _target(
    target_id: str, priority: str, text: str, met: bool, value: Any, established: bool | None = None
) -> dict[str, Any]:
    """`established` is False when the point estimate meets the target but the 95 % interval's bad end does
    not (spec 9.6: 'met, not statistically established'); None when there is no interval."""
    return {
        "id": target_id,
        "priority": priority,
        "target": text,
        "value": value,
        "met": bool(met),
        "established": established,
    }


def targets(
    main: dict[str, Any],
    unseen: dict[str, Any],
    b2: dict[str, Any],
    fa_interval: list[float | None],
    serving: dict[str, Any],
    lofto_mean_f1: float | None,
) -> list[dict[str, Any]]:
    ev, ep, ci = main["event"], main["episode"], main["episode"]["ci95"]

    def low(key: str) -> float | None:
        values = ci.get(key) or [None, None]
        return values[0]

    def at_least(key: str, floor: float) -> bool | None:
        bound = low(key)
        return None if bound is None else bound >= floor

    recall_ok = ep["incident_recall"] >= 0.90
    lead_ok = (ep["lead_time_median_s"] or 0) >= 300 and (ep["lead_time_p10_s"] or 0) >= 60
    fa_ok = ep["false_alerts_per_100_instance_days"] <= 1.0
    vs = b2
    ml10 = (
        vs["false_alert_reduction"] is not None
        and vs["false_alert_reduction"] >= 0.60
        and vs["incident_recall_model"] >= vs["incident_recall_rule"]
        and (vs["lead_median_gain_s"] or 0) >= 180
    )
    return [
        _target("ML-01", "M", "event PR-AUC >= 0.90", ev["pr_auc"] >= 0.90, ev["pr_auc"]),
        _target("ML-02", "M", "precision >= 0.90", ev["precision"] >= 0.90, ev["precision"]),
        _target("ML-03", "M", "recall >= 0.85", ev["recall"] >= 0.85, ev["recall"]),
        _target("ML-04", "M", "F1 >= 0.87", ev["f1"] >= 0.87, ev["f1"]),
        _target("ML-05", "M", "event false-positive rate <= 0.25 %", ev["fpr"] <= 0.0025, ev["fpr"]),
        _target(
            "ML-06",
            "M",
            "balanced accuracy >= 0.91 and MCC >= 0.85",
            ev["balanced_accuracy"] >= 0.91 and ev["mcc"] >= 0.85,
            {"balanced_accuracy": ev["balanced_accuracy"], "mcc": ev["mcc"]},
        ),
        _target(
            "ML-07",
            "M",
            "incident recall (alert before t_failure) >= 90 %",
            recall_ok,
            ep["incident_recall"],
            None
            if at_least("incident_recall", 0.90) is None
            else bool(recall_ok and at_least("incident_recall", 0.90)),
        ),
        _target(
            "ML-08",
            "M",
            "lead time median >= 5 min, 10th percentile >= 1 min",
            lead_ok,
            {"median_s": ep["lead_time_median_s"], "p10_s": ep["lead_time_p10_s"]},
            None
            if at_least("lead_time_median_s", 300) is None or at_least("lead_time_p10_s", 60) is None
            else bool(lead_ok and at_least("lead_time_median_s", 300) and at_least("lead_time_p10_s", 60)),
        ),
        _target(
            "ML-09",
            "M",
            "false alerts <= 1.0 per 100 instance-days",
            fa_ok,
            ep["false_alerts_per_100_instance_days"],
            None if fa_interval[1] is None else bool(fa_ok and fa_interval[1] <= 1.0),
        ),
        _target(
            "ML-10",
            "M",
            "versus B2: false alerts -60 % at >= incident recall, median lead +3 min",
            ml10,
            {k: v for k, v in vs.items() if k != "paired"} | {"wilcoxon_p": vs["paired"]["wilcoxon_p"]},
        ),
        _target(
            "ML-11",
            "S",
            "F1 on unseen services >= 0.80 (mean LOFTO F1 >= 0.70 reported, no gate)",
            unseen["event"]["f1"] >= 0.80,
            {"unseen_f1": unseen["event"]["f1"], "lofto_mean_f1": lofto_mean_f1},
        ),
        _target(
            "ML-12",
            "S",
            "calibration ECE <= 0.05",
            ev["ece"] is not None and ev["ece"] <= 0.05,
            ev["ece"],
        ),
        _target(
            "ML-13",
            "M",
            "model-call p99 <= 20 ms per 64-row batch, artefact <= 50 MB",
            serving["p99_ms"] <= 20.0 and serving["artefact_mb"] <= 50.0,
            serving,
        ),
    ]


# ---------------------------------------------------------------- LOFTO


def lofto(
    dataset: Dataset,
    plan: SplitPlan,
    seen: list[str],
    art: Artefact,
    val: Split,
    x_val: npt.NDArray[np.float32],
    test: Split,
    x_test: npt.NDArray[np.float32],
    seed: int,
) -> dict[str, Any]:
    estimator, params = art.manifest["estimator"], art.manifest["params"]
    ts = training_set(dataset, plan, seen, art.baseline, negative_fraction=0.05, seed=seed)
    y_val = val.frame["label"].to_numpy().astype(np.int8)
    val_scen = val.frame["scenario"].fillna("").to_numpy(str)
    val_fit = ~val.frame["label_excluded"].to_numpy()
    test_scen = test.frame["scenario"].fillna("").to_numpy(str)
    test_eval = ~test.frame["label_excluded"].to_numpy() & ~warmup_mask(test.frame)
    y_test = test.frame["label"].to_numpy().astype(np.int8)
    folds: dict[str, Any] = {}
    for scenario in SCENARIOS:
        if not np.any(ts.scenario == scenario):
            continue
        pipe = models.fit(estimator, params, ts, ts.scenario != scenario, seed)
        fit_rows = val_fit & (val_scen != scenario)
        calibrated = models.calibrate(estimator, pipe, x_val[fit_rows], y_val[fit_rows])
        thr = models.choose_threshold(
            y_val[fit_rows], models.calibrated_proba(estimator, pipe, calibrated, x_val[fit_rows])
        )
        # test rows of this scenario plus normal periods (no other incident scenario)
        rows = test_eval & ((test_scen == scenario) | ~np.char.startswith(test_scen, "S"))
        p = models.calibrated_proba(estimator, pipe, calibrated, x_test[rows])
        ev = event_metrics(y_test[rows], p, p >= thr.value, True)
        folds[scenario] = {
            "training_rows": int(np.sum(ts.scenario != scenario)),
            "threshold": thr.value,
            "test_rows": int(rows.sum()),
            "test_positives": ev.positives,
            "f1": ev.f1,
            "precision": ev.precision,
            "recall": ev.recall,
            "pr_auc": ev.pr_auc,
        }
    f1s = [f["f1"] for f in folds.values() if f["test_positives"] > 0]
    return {"training_rows_all": len(ts.y), "folds": folds, "mean_f1": float(np.mean(f1s)) if f1s else None}


# ---------------------------------------------------------------- the gate


def run_gate(
    dataset: Dataset,
    semver: str,
    *,
    registry: Path = REGISTRY,
    plan: SplitPlan | None = None,
    bootstrap: int = 1000,
    seed: int = 42,
    b2t: StaticRule | None = None,
    with_lofto: bool = True,
) -> dict[str, Any]:
    plan = plan or SplitPlan()
    art = load_artefact(semver, registry)
    unseen_services = plan.choose_unseen(dataset.services)
    seen = [s for s in dataset.services if s not in unseen_services]
    thr = art.threshold

    def score(split: Split) -> tuple[npt.NDArray[np.float32], npt.NDArray[np.float64]]:
        x = split_features(
            dataset, split, art.baseline, plan.test_days if split.name == "test" else plan.val_days
        )
        return x, np.asarray(art.model.predict_proba(x)[:, 1], dtype=np.float64)

    test_seen = load_split(dataset, plan, "test", services=seen)
    x_seen, p_seen = score(test_seen)
    main = evaluate_split(
        test_seen, p_seen, p_seen >= thr, calibrated=True, bootstrap=bootstrap, policy=art.policy
    )
    fa_ci = false_alert_interval(test_seen, p_seen >= thr, p_seen, art.policy, bootstrap)
    main["episode"]["ci95"]["false_alerts_per_100_instance_days"] = fa_ci

    rules: dict[str, Any] = {}
    for name, rule in (("B2", B2), ("B2t", b2t)):
        if rule is None:
            continue
        flags = rule_flags(test_seen.frame, rule)
        evaluation = evaluate_split(
            test_seen, flags.astype(float), flags, calibrated=False, policy=RULE_EPISODES, bootstrap=bootstrap
        )
        rules[name] = {"rule": rule.as_dict(), "test": evaluation, "versus": versus_rule(main, evaluation)}

    test_unseen = load_split(dataset, plan, "test", services=unseen_services)
    _, p_unseen = score(test_unseen)
    unseen = evaluate_split(
        test_unseen, p_unseen, p_unseen >= thr, calibrated=True, bootstrap=bootstrap, policy=art.policy
    )

    lofto_result = None
    if with_lofto:
        val = load_split(dataset, plan, "val", services=seen)
        x_val, _ = score(val)
        lofto_result = lofto(dataset, plan, seen, art, val, x_val, test_seen, x_seen, seed)

    size_mb = (art.folder / "pipeline.joblib").stat().st_size / 1e6
    serving = {"p99_ms": art.manifest["serving"]["p99_ms"], "artefact_mb": round(size_mb, 3)}
    goals = targets(
        main,
        unseen,
        rules["B2"]["versus"],
        fa_ci,
        serving,
        None if lofto_result is None else lofto_result["mean_f1"],
    )
    for part in (unseen, *(r["test"] for r in rules.values())):
        part.pop("outcomes", None)  # the model's own per-incident outcomes stay in the report
    must = [t for t in goals if t["priority"] == "M"]
    return {
        "model": f"{MODEL_NAME}/{semver}",
        "dataset": dataset.manifest["dataset"]["name"],
        "manifest_sha256": dataset.manifest_sha256,
        "threshold": thr,
        "episode_policy": {
            "openK": art.policy.open_k,
            "openN": art.policy.open_n,
            "closeN": art.policy.close_n,
        },
        "unseen_services": unseen_services,
        "targets": goals,
        "must_met": sum(t["met"] for t in must),
        "must_total": len(must),
        "test_seen": main,
        "test_unseen": unseen,
        "rules": rules,
        "lofto": lofto_result,
    }


def record_in_manifest(
    semver: str, report: dict[str, Any], report_path: str, registry: Path = REGISTRY
) -> None:
    """Adds the gate result to the manifest; the status stays as it is (sign-off is a person's, spec 9.9)."""
    path = registry / MODEL_NAME / semver / "manifest.json"
    manifest = json.loads(path.read_text("utf-8"))
    manifest["gate"] = {
        "report": report_path,
        "must_met": report["must_met"],
        "must_total": report["must_total"],
        "targets": {t["id"]: {"met": t["met"], "established": t["established"]} for t in report["targets"]},
        "supervisorSignOff": None,
    }
    folder = path.parent
    manifest["files"] = {
        name: sha256(folder / name)
        for name in sorted(
            {*manifest["files"], *(p.name for p in folder.iterdir() if p.suffix in {".md", ".html"})}
        )
    }
    path.write_text(json.dumps(manifest, indent=2, default=str) + "\n", "utf-8", newline="\n")
