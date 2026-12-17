"""Command line and run tracking on the tiny real dataset (runs are logged to a temporary folder)."""

from __future__ import annotations

import json

import numpy as np

from telemetry_ml.cli import main
from telemetry_ml.data import SplitPlan
from telemetry_ml.steps import evaluate_split, load_split
from telemetry_ml.tracking import log_run, test_scorings


def test_validate_and_eda_commands_log_their_runs(tiny, tmp_path, monkeypatch):
    monkeypatch.setenv("TELEMETRY_ML_TRACKING", str(tmp_path / "tracking"))
    code = main(["validate", "--dataset", str(tiny.root), "--out", str(tmp_path / "v.json")])
    report = json.loads((tmp_path / "v.json").read_text(encoding="utf-8"))
    assert code == (0 if report["ok"] else 1), "the exit code reports the validation result"
    assert report["rows"] == tiny.manifest["totals"]["rows"]
    assert main(["eda", "--dataset", str(tiny.root), "--out", str(tmp_path / "eda")]) == 0
    runs = [json.loads(line) for line in (tmp_path / "tracking" / "runs.jsonl").read_text().splitlines()]
    assert [r["kind"] for r in runs] == ["validate", "eda"]
    assert runs[0]["manifest_sha256"] == tiny.manifest_sha256
    assert runs[0]["git"]["commit"]
    assert runs[0]["environment"]["scikit-learn"] != "absent"


def test_test_scorings_are_counted(tmp_path):
    assert test_scorings(tmp_path) == 0
    log_run("evaluate", {"what": "release candidate 1"}, test_scoring=True, root=tmp_path)
    log_run("evaluate", {"what": "validation only"}, root=tmp_path)
    assert test_scorings(tmp_path) == 1


def test_split_loading_and_evaluation_on_real_data(tiny):
    plan = SplitPlan(train_days=(0,), val_days=(1,), test_days=(2,))
    val = load_split(tiny, plan, "val")
    assert len(val.frame) > 0
    assert (
        np.diff(val.frame["t_ms"].to_numpy())[
            val.frame["instance_id"].to_numpy()[1:] == val.frame["instance_id"].to_numpy()[:-1]
        ]
        > 0
    ).all()
    oracle = val.frame["label"].to_numpy().astype(bool)
    result = evaluate_split(val, oracle.astype(float), oracle, calibrated=False, bootstrap=50)
    assert result["event"]["recall"] > 0.99  # warm-up rows aside, the oracle is perfect
    assert result["episode"]["incident_recall"] > 0.9
    train = load_split(tiny, plan, "train")
    assert set(train.frame["instance_id"]) == set(val.frame["instance_id"])
