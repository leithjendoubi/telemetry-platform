"""Scoring one micro-batch of events with the registered model (FR-DET-01, 02, 05, 09).

The ONE scoring path: the Kafka consumer and POST /v1/predict both call `Scorer.score` (each with its own
WindowStore). Steps, timed for the latency profile of spec 4.3:
  window   - place every event in its instance's window (in batch order, so two events of one instance in the
             same micro-batch see each other);
  features - feature set v1 of all windows at once with the shared telemetry-features library;
  model    - ONE predict_proba call for the whole micro-batch (LAT-MODEL, BM-07).
Features are cast to float32 before predict_proba, as in training (telemetry_ml.featurise), so a live sample
and the same dataset row give the same probability.
"""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import numpy as np
from telemetry_features.features import F64, KEY, compute, sample_from_contract, stack, transform

from .registry import LoadedModel
from .windows import Placement, WindowStore

EXPLAIN_TOP = 3


def event_time_ms(event: dict[str, Any]) -> int:
    """The event's timestamp (RFC 3339) as epoch milliseconds."""
    moment = datetime.fromisoformat(str(event["timestamp"]).replace("Z", "+00:00"))
    return round(moment.timestamp() * 1000)


@dataclass(frozen=True)
class Scored:
    """One event's result: the contract's `prediction` object plus what the episode logic needs."""

    prediction: dict[str, Any]
    placement: Placement

    @property
    def probability(self) -> float:
        return float(self.prediction["probability"])

    @property
    def positive(self) -> bool:
        return bool(self.prediction["isAnomaly"])


@dataclass(frozen=True)
class BatchTimings:
    window_s: float
    features_s: float
    model_s: float


class Scorer:
    def __init__(self, model: LoadedModel, store: WindowStore | None = None) -> None:
        self.model = model
        self.store = store if store is not None else WindowStore()

    def score(self, events: Sequence[dict[str, Any]]) -> tuple[list[Scored], BatchTimings]:
        if not events:
            return [], BatchTimings(0.0, 0.0, 0.0)
        t0 = time.perf_counter()
        placements = [
            self.store.place(
                e["resource"]["instanceId"], event_time_ms(e), sample_from_contract(e["metrics"])
            )
            for e in events
        ]
        t1 = time.perf_counter()
        windows, times = stack([p.window for p in placements])
        services = [e["resource"]["serviceName"] for e in events]
        features = compute(windows, times, services, self.model.baseline).astype(np.float32)
        t2 = time.perf_counter()
        proba = self.model.pipeline.predict_proba(features)[:, 1]
        t3 = time.perf_counter()
        m = self.model
        scored = [
            Scored(
                {
                    "probability": min(max(float(p), 0.0), 1.0),
                    "isAnomaly": bool(p >= m.threshold),
                    "threshold": m.threshold,
                    "modelVersion": m.version,
                    "featureSetVersion": m.feature_set_version,
                    "warmup": placement.warmup,
                },
                placement,
            )
            for p, placement in zip(proba, placements, strict=True)
        ]
        return scored, BatchTimings(t1 - t0, t2 - t1, t3 - t2)


def explain(window: tuple[dict[str, F64], F64], top: int = EXPLAIN_TOP) -> list[dict[str, Any]]:
    """The `top` key metrics whose current value deviates most from the instance's previous samples in the
    window, in standard deviations (spec 8.3: model-agnostic and cheap). The standard deviation is floored at
    1 % of the mean's size plus 1e-3, so a metric that never moved cannot produce an infinite score."""
    values = transform(window[0])
    rows: list[dict[str, Any]] = []
    for name in KEY:
        series = values[name][0]
        current = float(series[-1])
        previous = series[:-1][~np.isnan(series[:-1])]
        if previous.size == 0:
            baseline, z = current, 0.0
        else:
            baseline = float(previous.mean())
            spread = max(float(previous.std()), 0.01 * abs(baseline) + 1e-3)
            z = (current - baseline) / spread
        rows.append({"feature": name, "value": current, "baseline": baseline, "zScore": round(z, 3)})
    rows.sort(key=lambda r: (-abs(r["zScore"]), r["feature"]))
    return rows[:top]
