"""Evaluation harness (spec 9.6): event metrics, incident outcomes, false alerts, bootstrap."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from telemetry_features.episodes import Episode

from telemetry_ml.data import Incident, IncidentWindow
from telemetry_ml.evaluation import (
    episode_metrics,
    evaluate,
    event_metrics,
    expected_calibration_error,
    instance_days,
)

MIN = 60_000


def incident(
    iid: str, inst: str, onset: int, failure: int | None, recovery: int, scenario: str = "S2"
) -> Incident:
    w = IncidentWindow(iid, scenario, inst, inst.rsplit("-", 1)[0], onset, failure, recovery, failure is None)
    return Incident(iid, scenario, failure is None, onset, failure, recovery, (w,))


def test_event_metrics_on_a_known_confusion_matrix():
    y = np.array([1, 1, 1, 1, 0, 0, 0, 0, 0, 0], dtype=np.int8)
    pred = np.array([1, 1, 1, 0, 1, 0, 0, 0, 0, 0], dtype=bool)  # tp 3, fn 1, fp 1, tn 5
    m = event_metrics(y, pred.astype(float), pred, calibrated=False)
    assert (m.precision, m.recall) == (0.75, 0.75)
    assert m.f1 == pytest.approx(0.75)
    assert m.fpr == pytest.approx(1 / 6)
    assert m.balanced_accuracy == pytest.approx((0.75 + 5 / 6) / 2)
    assert m.prevalence == pytest.approx(0.4)
    assert m.ece is None


def test_pr_auc_rewards_ranking_and_ece_rewards_calibration():
    y = np.array([0, 0, 0, 1, 1], dtype=np.int8)
    good = np.array([0.1, 0.2, 0.3, 0.8, 0.9])
    m = event_metrics(y, good, good > 0.5, calibrated=True)
    assert m.pr_auc == pytest.approx(1.0)
    perfect = np.array([0.0, 0.0, 0.0, 1.0, 1.0])
    assert expected_calibration_error(y, perfect) == pytest.approx(0.0)
    assert expected_calibration_error(y, np.full(5, 0.9)) == pytest.approx(0.5)


def test_detected_before_failure_gives_lead_time_and_late_alert_is_a_miss():
    incs = [
        incident("S2-1", "a-01", 10 * MIN, 30 * MIN, 40 * MIN),
        incident("S2-2", "b-01", 10 * MIN, 30 * MIN, 40 * MIN),
    ]
    eps = {
        "a-01": [Episode(open_ms=22 * MIN, close_ms=45 * MIN)],  # 8 min before failure
        "b-01": [Episode(open_ms=31 * MIN, close_ms=45 * MIN)],
    }  # after the failure: missed
    m = episode_metrics(eps, incs, days=2.0, bootstrap=0)
    assert (m.detected, m.incidents) == (1, 2)
    assert m.lead_time_median_s == pytest.approx(480.0)
    assert m.false_alerts == 0, "the late episode still overlaps its incident: not a false alert"


def test_false_alert_outside_incident_windows_and_recovery_buffer():
    incs = [incident("S2-1", "a-01", 10 * MIN, 30 * MIN, 40 * MIN)]
    eps = {
        "a-01": [
            Episode(open_ms=45 * MIN, close_ms=48 * MIN),  # inside the 10-min recovery buffer
            Episode(open_ms=200 * MIN, close_ms=210 * MIN),
        ],  # far away: false
        "c-01": [Episode(open_ms=1 * MIN, close_ms=3 * MIN)],
    }
    m = episode_metrics(eps, incs, days=4.0, bootstrap=0)
    assert m.false_alerts == 2
    assert m.false_alerts_per_100_instance_days == pytest.approx(50.0)
    assert m.episodes == 3


def test_self_healing_needs_only_an_overlapping_alert():
    incs = [incident("S3-1", "a-01", 10 * MIN, None, 25 * MIN, "S3")]
    m = episode_metrics({"a-01": [Episode(open_ms=20 * MIN, close_ms=None)]}, incs, days=1.0, bootstrap=0)
    assert m.detected == 1
    assert m.lead_time_median_s is None


def test_bootstrap_interval_contains_the_point_estimate():
    incs = [incident(f"S2-{i}", f"x{i}-01", 10 * MIN, 30 * MIN, 40 * MIN) for i in range(40)]
    eps = {f"x{i}-01": [Episode(open_ms=(15 + i % 10) * MIN, close_ms=50 * MIN)] for i in range(0, 40, 2)}
    m = episode_metrics(eps, incs, days=40.0, bootstrap=500)
    lo, hi = m.ci95["incident_recall"]
    assert lo is not None and hi is not None
    assert lo <= m.incident_recall <= hi
    assert 0.3 < lo < 0.5 < hi < 0.7


def test_evaluate_end_to_end_on_a_frame():
    t = np.arange(0, 60) * 15_000
    frame = pd.DataFrame(
        {
            "instance_id": ["a-01"] * 60,
            "t_ms": t,
            "label": [0] * 20 + [1] * 30 + [0] * 10,
            "label_excluded": [False] * 60,
        }
    )
    pred = frame["label"].to_numpy().astype(bool)
    inc = incident("S2-1", "a-01", int(t[18]), int(t[48]), int(t[49]))
    out = evaluate(frame, pred.astype(float), pred, [inc], calibrated=False, bootstrap=0)
    assert out["event"]["f1"] == pytest.approx(1.0)
    assert out["episode"]["detected"] == 1
    assert out["outcomes"][0]["lead_time_s"] == pytest.approx((48 - 22) * 15)  # opens on the 3rd positive
    assert instance_days(frame) == pytest.approx(60 * 15 / 86_400)
