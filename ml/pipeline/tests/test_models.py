"""Weeks 9-10: model helpers, featurisation of real days, registry, leakage checks and the train command."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest
from telemetry_features import features as tf

from telemetry_ml import models
from telemetry_ml.cli import main
from telemetry_ml.data import Dataset, SplitPlan
from telemetry_ml.featurise import COLUMNS, featurise_frame, fit_baseline
from telemetry_ml.leakage import check_truth_not_in_features, single_feature_auc
from telemetry_ml.policies import CANDIDATES
from telemetry_ml.registry import package, sha256
from telemetry_ml.training import TrainConfig, train

SMALL_PLAN = SplitPlan(train_days=(0, 1, 2), val_days=(3,), test_days=(4,))
FEW = {"isolation_forest": 1, "logistic_regression": 2, "random_forest": 1, "hist_gradient_boosting": 2}


def test_threshold_highest_recall_at_precision_floor() -> None:
    y = np.array([0, 0, 0, 0, 1, 0, 1, 1, 1, 1], dtype=np.int8)
    p = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95])
    thr = models.choose_threshold(y, p, 0.9)
    assert thr.feasible
    assert thr.value == 0.7  # 4 of 5 positives, precision 1.0; 0.5 would give precision 5/6 < 0.9
    assert thr.recall == pytest.approx(0.8)
    low = models.choose_threshold(y, p, 0.8)
    assert low.value == 0.5 and low.recall == 1.0


def test_threshold_infeasible_is_reported() -> None:
    y = np.array([1, 0, 1, 0], dtype=np.int8)
    p = np.array([0.4, 0.9, 0.3, 0.8])
    assert not models.choose_threshold(y, p, 0.9).feasible


def test_blocked_folds_expand_and_purge() -> None:
    day_ms = 86_400_000
    t = np.arange(0, 6 * day_ms, 60_000, dtype=np.int64)
    days = (t // day_ms).astype(np.int8)
    folds = models.blocked_folds(days, t)
    assert len(folds) == 2
    for fit_rows, valid in folds:
        assert t[fit_rows].max() < t[valid].min() - 30 * 60_000  # purge gap
        assert set(days[valid]) in ({2, 3}, {4, 5})
    assert set(days[folds[1][0]]) == {0, 1, 2, 3}  # expanding window
    with pytest.raises(ValueError, match="3 training days"):
        models.blocked_folds(days[days < 2], t[days < 2])


def test_select_budget_and_simplicity() -> None:
    r = {
        "isolation_forest": {"val_pr_auc": 0.99, "within_budget": False},
        "logistic_regression": {"val_pr_auc": 0.900, "within_budget": True},
        "hist_gradient_boosting": {"val_pr_auc": 0.903, "within_budget": True},
        "random_forest": {"val_pr_auc": 0.95, "within_budget": False},
    }
    assert models.select(r) == "logistic_regression"  # tie within 0.005 -> simpler
    r["hist_gradient_boosting"]["val_pr_auc"] = 0.92
    assert models.select(r) == "hist_gradient_boosting"
    assert models.select({"random_forest": {"val_pr_auc": 1.0, "within_budget": False}}) is None


def test_budget() -> None:
    assert models.within_budget({"p99_ms": 19.0, "artefact_bytes": 1e6})
    assert not models.within_budget({"p99_ms": 21.0, "artefact_bytes": 1e6})
    assert not models.within_budget({"p99_ms": 1.0, "artefact_bytes": 60 * 1024 * 1024})


def test_featurise_frame_continues_across_days(tiny: Dataset) -> None:
    plan = SplitPlan(train_days=(0,), val_days=(1,), test_days=(2,))
    services = tiny.services[:3]
    baseline = fit_baseline(tiny, plan, services)
    days = [tiny.read_day(d, COLUMNS) for d in tiny.days]
    days = [d[d["service_name"].isin(services)].reset_index(drop=True) for d in days]
    x0, tails = featurise_frame(days[0], baseline)
    x1, _ = featurise_frame(days[1], baseline, tails)
    one = days[0]["instance_id"].iloc[0]
    whole_frame = (
        np.concatenate([d[d["instance_id"] == one].index.to_numpy() for d in days[:1]]),
        days[1][days[1]["instance_id"] == one].index.to_numpy(),
    )
    raw = {
        m: np.concatenate([d[d["instance_id"] == one][m].to_numpy(float) for d in days])
        for m in tf.RAW_METRICS
    }
    t = np.concatenate([d[d["instance_id"] == one]["t_ms"].to_numpy(float) for d in days])
    whole = tf.featurise_series(raw, t, str(days[0]["service_name"].iloc[0]), baseline)
    n0 = len(whole_frame[0])
    np.testing.assert_allclose(x1[whole_frame[1]], whole[n0:].astype(np.float32), rtol=1e-6)
    assert np.isfinite(x0).all() and np.isfinite(x1).all()


def test_registry_is_immutable_and_hashed(tmp_path: Path, tiny: Dataset) -> None:
    from sklearn.dummy import DummyClassifier

    plan = SplitPlan(train_days=(0,), val_days=(1,), test_days=(2,))
    baseline = fit_baseline(tiny, plan, tiny.services[:2])
    model = DummyClassifier().fit(np.zeros((4, 62)), [0, 1, 0, 1])
    out = package(
        model, baseline, semver="0.1.0", threshold=0.5, metadata={"estimator": "dummy"}, root=tmp_path
    )
    manifest = json.loads((out / "manifest.json").read_text("utf-8"))
    assert manifest["status"] == "STAGED"
    assert manifest["featureNames"] == list(tf.FEATURE_NAMES)
    assert manifest["files"]["pipeline.joblib"] == sha256(out / "pipeline.joblib")
    assert "scikit-learn" in manifest["libraries"]
    with pytest.raises(FileExistsError):
        package(model, baseline, semver="0.1.0", threshold=0.5, metadata={}, root=tmp_path)


def test_leakage_checks_name_suspects() -> None:
    assert check_truth_not_in_features()["ok"]
    rng = np.random.default_rng(1)
    y = (rng.random(2000) < 0.1).astype(np.int8)
    x = rng.normal(size=(2000, 62)).astype(np.float32)
    assert single_feature_auc(x, y)["ok"]
    x[:, 5] = y  # a feature that IS the label
    report = single_feature_auc(x, y)
    assert not report["ok"]
    assert report["suspects_auc_gt_0_995"] == [tf.FEATURE_NAMES[5]]


@pytest.fixture(scope="module")
def trained(tiny4: Dataset, tmp_path_factory: pytest.TempPathFactory) -> tuple[dict, Path]:
    registry = tmp_path_factory.mktemp("registry")
    config = TrainConfig(
        plan=SMALL_PLAN,
        negative_fraction=0.3,
        search_fraction=0.5,
        trials=FEW,
        bootstrap=20,
        semver="0.0.1",
        registry=registry,
    )
    return train(tiny4, config), registry


def test_train_end_to_end(trained: tuple[dict, Path]) -> None:
    report, registry = trained
    assert set(report["candidates"]) == set(models.CANDIDATES)
    assert report["leakage"]["ok"], report["leakage"]
    for name, r in report["candidates"].items():
        assert r["val_pr_auc"] > 2 * r["val"]["event"]["prevalence"], name  # better than chance
        assert len(r["search"]) == FEW[name]
    assert report["winner"] in models.SUPERVISED
    manifest = json.loads((registry / "telemetry-anomaly" / "0.0.1" / "manifest.json").read_text("utf-8"))
    assert manifest["estimator"] == report["winner"]
    assert manifest["threshold"] == report["candidates"][report["winner"]]["threshold"]["value"]
    chosen = report["candidates"][report["winner"]]["episode_policy"]
    assert manifest["episodePolicy"] == {k: chosen[k] for k in ("openK", "openN", "closeN")}
    assert len(chosen["trace"]) == len(CANDIDATES)


def test_unseen_services_never_trained_on(trained: tuple[dict, Path]) -> None:
    report, _ = trained
    checks = report["leakage"]["checks"]
    assert checks["unseen_services"]["in_training"] == []
    assert checks["baseline_fit_scope"]["unseen_in_table"] == []
    assert checks["split_times"]["last_training_row_to_val_start_min"] >= 30


def test_cli_train_logs_run(
    tiny4: Dataset, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, trained: tuple[dict, Path]
) -> None:
    import telemetry_ml.training as training

    monkeypatch.setenv("TELEMETRY_ML_TRACKING", str(tmp_path / "tracking"))
    monkeypatch.setattr(training, "train", lambda dataset, config: trained[0])
    out = tmp_path / "report.json"
    assert main(["train", "--dataset", str(tiny4.root), "--out", str(out)]) == 0
    run = json.loads((tmp_path / "tracking" / "runs.jsonl").read_text("utf-8").splitlines()[-1])
    assert run["kind"] == "train" and run["winner"] == trained[0]["winner"]
    assert json.loads(out.read_text("utf-8"))["winner"] == trained[0]["winner"]


def test_contract_names_map_like_the_simulator():
    """A live event and a dataset row of the same sample must give the same features (FR-MLP-02)."""
    from fleet_sim.model import METRICS
    from telemetry_features.features import CONTRACT_METRICS

    assert CONTRACT_METRICS == METRICS


class ConstantModel:
    def predict_proba(self, rows):
        return np.zeros((len(rows), 2))


def test_serving_cost_uses_the_quietest_round() -> None:
    """Week 13: a busy machine slowed one training run's measurement 7-fold and changed the selected model;
    the cost is the quietest of several rounds (the model's own cost, not the neighbours')."""

    durations = iter([0.050] * 10 + [0.005] * 10 + [0.040] * 10)  # seconds per call: busy, quiet, busy
    clock = {"now": 0.0, "start": True}

    def timer() -> float:
        if not clock["start"]:
            clock["now"] += next(durations)
        clock["start"] = not clock["start"]
        return clock["now"]

    cost = models.serving_cost(
        ConstantModel(), np.zeros((64, 3), np.float32), repeats=10, rounds=3, timer=timer
    )
    assert cost["p99_ms"] == pytest.approx(5.0)
    assert cost["round_p99_ms"] == pytest.approx([50.0, 5.0, 40.0])
    assert models.within_budget(cost)


def test_power_throttling_opt_out_on_windows() -> None:
    import sys

    from telemetry_ml.host import disable_power_throttling

    assert disable_power_throttling() is (True if sys.platform == "win32" else None)
