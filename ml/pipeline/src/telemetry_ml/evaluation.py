"""Evaluation harness of spec 9.6, used for every detector (B2, B2t, ML candidates).

Event level (grace zones and recovery buffers excluded, `label_excluded`): PR-AUC (average precision),
precision, recall, F1, false-positive rate, balanced accuracy, MCC, plain accuracy with the prevalence, and
the expected calibration error.

Episode level: predictions become episodes with the policy of spec 7.3 (telemetry_features.episodes), then
- an incident is DETECTED when an episode on one of its affected instances opens in [onset, failure)
  (self-healing incidents: any episode overlapping [onset, recovery]); lead time = failure - open;
- a FALSE ALERT is an episode that overlaps no incident window [onset, recovery + 10-min buffer] of its
  instance (benign confounders count as false alerts, spec 9.2); reported per 100 instance-days.
Confidence intervals: 1,000 bootstrap resamples over incidents (recall, lead-time median and 10th percentile).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd
from sklearn.metrics import average_precision_score, matthews_corrcoef
from telemetry_features.episodes import SPEC_POLICY, Episode, EpisodePolicy, episodes_offline

from .data import Incident

BUFFER_MS = 10 * 60_000  # spec 9.2 recovery buffer


@dataclass
class EventMetrics:
    rows: int
    positives: int
    prevalence: float
    pr_auc: float
    precision: float
    recall: float
    f1: float
    fpr: float
    balanced_accuracy: float
    mcc: float
    accuracy: float
    ece: float | None


def _safe_div(a: float, b: float) -> float:
    return float(a / b) if b else 0.0


def expected_calibration_error(
    y: npt.NDArray[np.int8], prob: npt.NDArray[np.floating], bins: int = 10
) -> float:
    """ECE with equal-width bins: sum over bins of (share of samples) x |mean probability - positive rate|."""
    edges = np.linspace(0.0, 1.0, bins + 1)
    index = np.clip(np.digitize(prob, edges[1:-1]), 0, bins - 1)
    total = len(y)
    ece = 0.0
    for b in range(bins):
        in_bin = index == b
        if in_bin.any():
            ece += in_bin.sum() / total * abs(float(prob[in_bin].mean()) - float(y[in_bin].mean()))
    return float(ece)


def event_metrics(
    y: npt.NDArray[np.int8], score: npt.NDArray[np.floating], pred: npt.NDArray[np.bool_], calibrated: bool
) -> EventMetrics:
    """`y`, `score`, `pred` of the rows to evaluate (excluded rows already removed). `score` is a probability
    when `calibrated`, else any ranking score (then no ECE)."""
    y = y.astype(np.int8)
    tp = int(np.sum(pred & (y == 1)))
    fp = int(np.sum(pred & (y == 0)))
    fn = int(np.sum(~pred & (y == 1)))
    tn = int(np.sum(~pred & (y == 0)))
    precision = _safe_div(tp, tp + fp)
    recall = _safe_div(tp, tp + fn)
    tnr = _safe_div(tn, tn + fp)
    positives = int(y.sum())
    return EventMetrics(
        rows=len(y),
        positives=positives,
        prevalence=_safe_div(positives, len(y)),
        pr_auc=float(average_precision_score(y, score)) if 0 < positives < len(y) else 0.0,
        precision=precision,
        recall=recall,
        f1=_safe_div(2 * precision * recall, precision + recall),
        fpr=_safe_div(fp, fp + tn),
        balanced_accuracy=(recall + tnr) / 2,
        mcc=float(matthews_corrcoef(y, pred)) if 0 < positives < len(y) else 0.0,
        accuracy=_safe_div(tp + tn, len(y)),
        ece=expected_calibration_error(y, np.asarray(score, dtype=np.float64)) if calibrated else None,
    )


@dataclass
class IncidentOutcome:
    incident_id: str
    scenario: str
    self_healing: bool
    detected: bool
    lead_time_s: float | None  # failure - first qualifying alert open; None when missed or self-healing


@dataclass
class EpisodeMetrics:
    incidents: int
    detected: int
    incident_recall: float
    lead_time_median_s: float | None
    lead_time_p10_s: float | None
    episodes: int
    false_alerts: int
    instance_days: float
    false_alerts_per_100_instance_days: float
    recall_by_scenario: dict[str, float] = field(default_factory=dict)
    ci95: dict[str, list[float | None]] = field(default_factory=dict)
    outcomes: list[IncidentOutcome] = field(default_factory=list)


def episodes_by_instance(
    frame: pd.DataFrame, pred: npt.NDArray[np.bool_], prob: npt.NDArray[np.floating], policy: EpisodePolicy
) -> dict[str, list[Episode]]:
    """`frame` sorted by instance then time (columns instance_id, t_ms); pred/prob aligned with it."""
    ids = frame["instance_id"].to_numpy()
    t = frame["t_ms"].to_numpy()
    starts = np.flatnonzero(np.r_[True, ids[1:] != ids[:-1]])
    ends = np.r_[starts[1:], len(ids)]
    return {
        str(ids[s]): episodes_offline(t[s:e], pred[s:e], prob[s:e], policy)
        for s, e in zip(starts, ends, strict=True)
    }


def instance_days(frame: pd.DataFrame, interval_ms: int = 15_000) -> float:
    span = frame.groupby("instance_id")["t_ms"].agg(["min", "max"])
    return float(((span["max"] - span["min"] + interval_ms) / 86_400_000).sum())


def episode_metrics(
    episodes: dict[str, list[Episode]],
    incidents: list[Incident],
    days: float,
    *,
    bootstrap: int = 1000,
    seed: int = 42,
) -> EpisodeMetrics:
    """Incident recall, lead time and false alerts for the given incidents (those of the evaluated split and
    instances) and the episodes of the same rows."""
    windows_of: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for inc in incidents:
        for w in inc.windows:
            windows_of[w.instance_id].append((w.onset_ms, w.recovery_ms + BUFFER_MS))
    outcomes = []
    for inc in incidents:
        best_lead: float | None = None
        detected = False
        for w in inc.windows:
            for ep in episodes.get(w.instance_id, []):
                closes = ep.close_ms if ep.close_ms is not None else np.iinfo(np.int64).max
                if inc.self_healing or w.failure_ms is None:
                    if ep.open_ms <= w.recovery_ms and closes >= w.onset_ms:
                        detected = True
                elif w.onset_ms <= ep.open_ms < w.failure_ms:
                    detected = True
                    lead = (w.failure_ms - ep.open_ms) / 1000
                    best_lead = lead if best_lead is None else max(best_lead, lead)
        outcomes.append(IncidentOutcome(inc.incident_id, inc.scenario, inc.self_healing, detected, best_lead))
    false_alerts = 0
    total_episodes = 0
    for instance, eps in episodes.items():
        spans = windows_of.get(instance, [])
        for ep in eps:
            total_episodes += 1
            closes = ep.close_ms if ep.close_ms is not None else np.iinfo(np.int64).max
            if not any(ep.open_ms <= hi and closes >= lo for lo, hi in spans):
                false_alerts += 1
    detected_n = sum(o.detected for o in outcomes)
    leads = np.array([o.lead_time_s for o in outcomes if o.lead_time_s is not None])
    by_scenario: dict[str, list[bool]] = defaultdict(list)
    for o in outcomes:
        by_scenario[o.scenario].append(o.detected)
    return EpisodeMetrics(
        incidents=len(outcomes),
        detected=detected_n,
        incident_recall=_safe_div(detected_n, len(outcomes)),
        lead_time_median_s=float(np.median(leads)) if len(leads) else None,
        lead_time_p10_s=float(np.percentile(leads, 10)) if len(leads) else None,
        episodes=total_episodes,
        false_alerts=false_alerts,
        instance_days=round(days, 3),
        false_alerts_per_100_instance_days=_safe_div(100 * false_alerts, days),
        recall_by_scenario={k: _safe_div(sum(v), len(v)) for k, v in sorted(by_scenario.items())},
        ci95=bootstrap_ci(outcomes, bootstrap, seed),
        outcomes=outcomes,
    )


def bootstrap_ci(outcomes: list[IncidentOutcome], n: int, seed: int) -> dict[str, list[float | None]]:
    """95 % percentile intervals over incidents (spec 9.6): recall, lead-time median and 10th percentile."""
    if not outcomes or n <= 0:
        return {}
    rng = np.random.default_rng(seed)
    detected = np.array([o.detected for o in outcomes], dtype=float)
    lead = np.array([np.nan if o.lead_time_s is None else o.lead_time_s for o in outcomes])
    recall, med, p10 = [], [], []
    for _ in range(n):
        idx = rng.integers(0, len(outcomes), len(outcomes))
        recall.append(detected[idx].mean())
        sample = lead[idx]
        sample = sample[~np.isnan(sample)]
        if len(sample):
            med.append(np.median(sample))
            p10.append(np.percentile(sample, 10))

    def interval(values: list[float]) -> list[float | None]:
        if not values:
            return [None, None]
        return [float(np.percentile(values, 2.5)), float(np.percentile(values, 97.5))]

    return {
        "incident_recall": interval(recall),
        "lead_time_median_s": interval(med),
        "lead_time_p10_s": interval(p10),
    }


def evaluate(
    frame: pd.DataFrame,
    score: npt.NDArray[np.floating],
    pred: npt.NDArray[np.bool_],
    incidents: list[Incident],
    *,
    calibrated: bool,
    policy: EpisodePolicy = SPEC_POLICY,
    warmup: npt.NDArray[np.bool_] | None = None,
    bootstrap: int = 1000,
) -> dict[str, Any]:
    """Both levels for the rows of `frame` (sorted by instance then time; columns instance_id, t_ms, label,
    label_excluded). Warm-up rows (FR-DET-09) are left out of event metrics and count as negatives for
    episodes. `incidents`: the incidents owned by the evaluated split, restricted to its instances."""
    warm = np.zeros(len(frame), dtype=bool) if warmup is None else warmup
    keep = ~frame["label_excluded"].to_numpy() & ~warm
    events = event_metrics(frame["label"].to_numpy()[keep], score[keep], pred[keep], calibrated)
    eps = episodes_by_instance(frame, pred & ~warm, np.where(warm, 0.0, score), policy)
    episode = episode_metrics(eps, incidents, instance_days(frame), bootstrap=bootstrap)
    result: dict[str, Any] = {"event": asdict(events), "episode": asdict(episode)}
    result["episode"].pop("outcomes")
    result["outcomes"] = [asdict(o) for o in episode.outcomes]
    return result


def incidents_for(
    incidents: list[Incident], split: str, splits: dict[str, str], instances: set[str]
) -> list[Incident]:
    """Incidents owned by `split` with their windows restricted to `instances` (dropping empty ones)."""
    out = []
    for inc in incidents:
        if splits.get(inc.incident_id) != split:
            continue
        windows = tuple(w for w in inc.windows if w.instance_id in instances)
        if windows:
            out.append(
                Incident(
                    inc.incident_id,
                    inc.scenario,
                    inc.self_healing,
                    inc.onset_ms,
                    inc.failure_ms,
                    inc.recovery_ms,
                    windows,
                )
            )
    return out
