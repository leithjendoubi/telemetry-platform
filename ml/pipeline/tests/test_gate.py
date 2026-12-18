"""ML gate (week 13): one test scoring of a registered candidate, targets ML-01..13, documents, guards."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest

from telemetry_ml import gate
from telemetry_ml.cli import main
from telemetry_ml.data import Dataset, SplitPlan
from telemetry_ml.documents import evaluation_html, model_card
from telemetry_ml.training import TrainConfig, train

PLAN = SplitPlan(train_days=(0, 1, 2), val_days=(3,), test_days=(4,))
FEW = {"isolation_forest": 1, "logistic_regression": 1, "random_forest": 1, "hist_gradient_boosting": 2}


@pytest.fixture(scope="module")
def registered(tiny5: Dataset, tmp_path_factory: pytest.TempPathFactory) -> Path:
    registry = tmp_path_factory.mktemp("registry")
    config = TrainConfig(
        plan=PLAN,
        negative_fraction=0.3,
        search_fraction=0.5,
        trials=FEW,
        candidates=("hist_gradient_boosting",),
        bootstrap=10,
        semver="0.0.1",
        registry=registry,
    )
    report = train(tiny5, config)
    assert report.get("artefact") == "0.0.1", {
        n: (c.get("serving"), c["within_budget"]) for n, c in report["candidates"].items()
    }
    return registry


@pytest.fixture(scope="module")
def report(tiny5: Dataset, registered: Path) -> dict:
    """The gate run, with a spy on models.fit that keeps the training rows of every fit (LOFTO check)."""
    fits: list[tuple[np.ndarray, np.ndarray]] = []
    real_fit = gate.models.fit

    def spy(estimator, params, ts, mask, seed):  # type: ignore[no-untyped-def]
        fits.append((ts.scenario.copy(), np.asarray(mask).copy()))
        return real_fit(estimator, params, ts, mask, seed)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(gate.models, "fit", spy)
        result = gate.run_gate(tiny5, "0.0.1", registry=registered, plan=PLAN, bootstrap=20)
    result["_fits"] = fits
    return result


def test_gate_evaluates_every_target_with_the_served_decision_logic(report: dict, registered: Path) -> None:
    manifest = json.loads((registered / "telemetry-anomaly" / "0.0.1" / "manifest.json").read_text("utf-8"))
    assert [t["id"] for t in report["targets"]] == [f"ML-{i:02d}" for i in range(1, 14)]
    assert report["must_total"] == 11  # ML-11 and ML-12 are S
    assert report["threshold"] == manifest["threshold"]
    assert report["episode_policy"] == manifest["episodePolicy"]
    assert report["test_seen"]["split"] == "test"
    assert report["test_unseen"]["instances"] == 5
    assert "B2" in report["rules"] and "paired" in report["rules"]["B2"]["versus"]
    ml13 = next(t for t in report["targets"] if t["id"] == "ML-13")
    assert ml13["value"]["p99_ms"] == manifest["serving"]["p99_ms"]
    assert len(report["test_seen"]["episode"]["ci95"]["false_alerts_per_100_instance_days"]) == 2


def test_lofto_trains_without_the_held_out_scenario(report: dict) -> None:
    folds = report["lofto"]["folds"]
    assert folds, "at least one scenario in the tiny training days"
    fits = report["_fits"]
    assert len(fits) == len(folds), "one fit per fold"
    for scenario, (scenarios, mask) in zip(folds, fits, strict=True):
        assert not np.any(mask & (scenarios == scenario)), f"fold {scenario} trained on its own scenario"
        assert np.any(mask), scenario
        assert folds[scenario]["training_rows"] == int(mask.sum())


def test_documents_and_manifest_record(report: dict, registered: Path) -> None:
    folder = registered / "telemetry-anomaly" / "0.0.1"
    manifest = json.loads((folder / "manifest.json").read_text("utf-8"))
    (folder / "model_card.md").write_text(model_card(report, manifest), "utf-8")
    (folder / "evaluation_report.html").write_text(evaluation_html(report), "utf-8")
    gate.record_in_manifest("0.0.1", report, "ml/reports/gate/x.json", registry=registered)
    after = json.loads((folder / "manifest.json").read_text("utf-8"))
    assert after["status"] == "STAGED", "only the supervisor's sign-off makes a model VERIFIED"
    assert after["gate"]["supervisorSignOff"] is None
    assert {"model_card.md", "evaluation_report.html", "pipeline.joblib"} <= set(after["files"])
    assert gate.load_artefact("0.0.1", registered).manifest["gate"]["must_total"] == 11  # hashes still match
    card = (folder / "model_card.md").read_text("utf-8")
    assert "## Limits" in card and "ML-09" in card


def test_targets_verdicts() -> None:
    def make(**episode):
        ep = {
            "incident_recall": 0.95,
            "lead_time_median_s": 600.0,
            "lead_time_p10_s": 120.0,
            "false_alerts_per_100_instance_days": 0.8,
            "ci95": {
                "incident_recall": [0.85, 0.99],
                "lead_time_median_s": [500.0, 700.0],
                "lead_time_p10_s": [90.0, 150.0],
            },
        }
        ep.update(episode)
        ev = {
            "pr_auc": 0.95,
            "precision": 0.92,
            "recall": 0.9,
            "f1": 0.91,
            "fpr": 0.001,
            "balanced_accuracy": 0.95,
            "mcc": 0.9,
            "ece": 0.02,
        }
        return {"event": ev, "episode": ep}

    vs = {
        "false_alert_reduction": 0.9,
        "incident_recall_model": 0.95,
        "incident_recall_rule": 0.85,
        "lead_median_gain_s": 200.0,
        "paired": {"wilcoxon_p": 0.01},
    }
    goals = {
        t["id"]: t
        for t in gate.targets(make(), make(), vs, [0.4, 1.3], {"p99_ms": 8.0, "artefact_mb": 0.4}, 0.75)
    }
    assert all(t["met"] for t in goals.values())
    assert (
        goals["ML-07"]["established"] is False
    )  # 0.85 lower bound < 0.90: "met, not statistically established"
    assert goals["ML-09"]["established"] is False  # upper bound 1.3 > 1.0
    assert goals["ML-08"]["established"] is True
    missed = {
        t["id"]: t
        for t in gate.targets(
            make(false_alerts_per_100_instance_days=1.2),
            make(),
            {**vs, "lead_median_gain_s": 100.0},
            [0.9, 1.5],
            {"p99_ms": 25.0, "artefact_mb": 0.4},
            None,
        )
    }
    assert not missed["ML-09"]["met"] and not missed["ML-10"]["met"] and not missed["ML-13"]["met"]


def test_paired_leads_count_misses_as_zero() -> None:
    model = [
        {"incident_id": "a", "self_healing": False, "lead_time_s": 600.0},
        {"incident_id": "b", "self_healing": False, "lead_time_s": None},
        {"incident_id": "c", "self_healing": True, "lead_time_s": None},
    ]
    rule = [
        {"incident_id": "a", "self_healing": False, "lead_time_s": 100.0},
        {"incident_id": "b", "self_healing": False, "lead_time_s": 50.0},
        {"incident_id": "c", "self_healing": True, "lead_time_s": None},
    ]
    out = gate.paired_leads(model, rule)
    assert out["incidents"] == 2
    assert out["median_difference_s"] == pytest.approx((500 - 50) / 2)


def test_seed_study_uses_validation_only_and_varies_the_draw(tiny5: Dataset, registered: Path) -> None:
    from telemetry_ml import seeds

    splits: list[str] = []
    rows: list[int] = []
    real_load, real_fit = seeds.load_split, seeds.models.fit

    def load_spy(dataset, plan, name, **kw):  # type: ignore[no-untyped-def]
        splits.append(name)
        return real_load(dataset, plan, name, **kw)

    def fit_spy(estimator, params, ts, mask, seed):  # type: ignore[no-untyped-def]
        rows.append(int(np.sum(mask)))
        return real_fit(estimator, params, ts, mask, seed)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(seeds, "load_split", load_spy)
        mp.setattr(seeds.models, "fit", fit_spy)
        out = seeds.seed_study(tiny5, "0.0.1", seeds=(1, 2, 3), plan=PLAN, registry=registered)
    assert splits == ["val"], "the seed study never reads the test split (spec 9.3)"
    assert [r["seed"] for r in out["runs"]] == [1, 2, 3]
    assert len(set(rows)) > 1, "each seed draws its own negatives"
    assert {"pr_auc", "f1", "threshold"} <= set(out["summary"])
    pr_auc = out["summary"]["pr_auc"]
    assert pr_auc["min"] <= pr_auc["mean"] <= pr_auc["max"]


def test_cli_gate_needs_confirmation_and_respects_the_limit(
    tiny5: Dataset, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TELEMETRY_ML_TRACKING", str(tmp_path / "tracking"))
    called = []
    monkeypatch.setattr(gate, "run_gate", lambda *a, **k: called.append(a))
    assert main(["gate", "--dataset", str(tiny5.root), "--version", "0.0.1"]) == 2
    (tmp_path / "tracking").mkdir()
    (tmp_path / "tracking" / "test-scorings.jsonl").write_text('{"run_id": 1}\n' * 3, "utf-8")
    args = ["gate", "--dataset", str(tiny5.root), "--version", "0.0.1", "--confirm-test-scoring"]
    assert main(args) == 2
    assert called == [], "no test scoring without confirmation or beyond 3"
