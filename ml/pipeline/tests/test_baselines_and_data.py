"""B2/B2t rules, splits and leakage control (spec 9.3, 13.3), validation and EDA on a real tiny dataset."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from telemetry_ml.baselines import B2, StaticRule, rule_flags, tune
from telemetry_ml.data import DAY_MS, Incident, SplitPlan
from telemetry_ml.eda import run_eda
from telemetry_ml.steps import warmup_mask
from telemetry_ml.validate import validate


def frame_of(instances: dict[str, list[float]], **const: float) -> pd.DataFrame:
    rows = []
    for inst, cpu in instances.items():
        for i, c in enumerate(cpu):
            rows.append(
                {
                    "instance_id": inst,
                    "t_ms": i * 15_000,
                    "cpu_usage_pct": c,
                    "http_p95_ms": 50.0,
                    "http_error_pct": 0.1,
                    "mem_used_bytes": 1,
                    "mem_limit_bytes": 10,
                    **const,
                }
            )
    return pd.DataFrame(rows)


def test_cpu_rule_needs_three_consecutive_samples_of_the_same_instance():
    f = frame_of({"a-01": [90, 90, 50, 90, 90, 90], "b-01": [90, 90, 90]})
    flags = rule_flags(f, B2)
    assert flags.tolist() == [False, False, False, False, False, True, False, False, True]
    # the last two samples of a-01 and the first of b-01 must not count as one run (instance boundary)
    f2 = frame_of({"a-01": [50, 90, 90], "b-01": [90, 50, 50]})
    assert not rule_flags(f2, B2).any()


def test_memory_rule_fires_on_one_sample():
    f = frame_of({"a-01": [10, 10]})
    f.loc[1, "mem_used_bytes"] = 95
    f.loc[:, "mem_limit_bytes"] = 100
    assert rule_flags(f, B2).tolist() == [False, True]


def test_tuning_finds_a_better_threshold_on_validation_data():
    rng = np.random.default_rng(1)
    cpu = list(rng.uniform(30, 60, 400)) + [70] * 40 + list(rng.uniform(30, 60, 200))
    f = frame_of({"a-01": cpu})
    f["label"] = [0] * 400 + [1] * 40 + [0] * 200
    f["label_excluded"] = False
    rule, trace = tune(f)
    assert rule.cpu_pct < 70, "a fault at 70 % CPU is invisible to the 80 % rule"
    assert trace[-1]["f1"] > trace[0]["f1"]
    assert isinstance(rule, StaticRule)


def test_split_mask_purges_boundaries_and_keeps_straddling_incidents_in_the_earlier_split():
    plan = SplitPlan()
    start = 0
    b_val = 6 * DAY_MS
    t = np.array([b_val - 40 * 60_000, b_val - 10 * 60_000, b_val + 60_000, b_val + 5 * 60_000])
    frame = pd.DataFrame({"t_ms": t, "incident_id": ["", "", "S2-x", ""]})
    owners = {"S2-x": "train"}
    assert plan.row_mask(frame, "train", start, owners).tolist() == [True, False, False, False]
    assert plan.row_mask(frame, "val", start, owners).tolist() == [False, False, False, True]


def test_incident_split_and_unseen_choice_are_deterministic():
    plan = SplitPlan()
    inc = Incident("S1-1", "S1", False, 7 * DAY_MS + 5, None, 7 * DAY_MS + 9, ())
    assert plan.incident_split(inc, 0) == "test"
    early = Incident("S1-0", "S1", False, -60_000, None, 60_000, ())
    assert plan.incident_split(early, 0) == "train"
    services = [f"svc-{i:02d}" for i in range(35)]
    assert plan.choose_unseen(services) == plan.choose_unseen(list(reversed(services)))
    assert len(plan.choose_unseen(services)) == 5
    with pytest.raises(ValueError):
        plan.split_of_day(12)


def test_warmup_marks_the_first_samples_of_every_instance():
    f = pd.DataFrame({"instance_id": ["a"] * 25 + ["b"] * 3})
    w = warmup_mask(f)
    assert w.sum() == 23
    assert w[:20].all() and not w[20:25].any() and w[25:].all()


def test_validation_of_a_real_generated_dataset_passes_and_catches_a_label_flip(tiny, tmp_path):
    report = validate(tiny, log=lambda _m: None)
    assert report.rows == tiny.manifest["totals"]["rows"]
    assert all(d.label_mismatch == 0 and not d.schema_errors for d in report.days)
    assert report.duplicate_event_ids == 0
    # planted label error: flip one normal row to positive in a copy of the first day
    day = tiny.read_day(tiny.days[0])
    from telemetry_ml.validate import expected_labels

    label, _, _, near = expected_labels(day, tiny)
    i = int(np.flatnonzero((label == 0) & ~near & (day["scenario"] == "").to_numpy())[0])
    day.loc[i, "label"] = 1
    label2, _, _, _ = expected_labels(day, tiny)
    assert (day["label"].to_numpy() != label2).sum() == 1


def test_eda_report_is_written(tiny, tmp_path):
    run_eda(tiny, tmp_path, sample_days=1)
    text = (tmp_path / "eda-report.md").read_text(encoding="utf-8")
    assert "## 4. Scenario and confounder signatures" in text
    assert (tmp_path / "correlations.png").stat().st_size > 1000
