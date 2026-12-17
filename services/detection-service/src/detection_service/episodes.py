"""Anomaly episodes per instance (FR-DET-04, spec 7.3): predictions in, anomaly.episode.v1 records out.

The hysteresis rule itself is the shared EpisodeTracker of telemetry-features (the evaluation harness scores
the models with the same rule, offline). This module adds what the service needs:
- only in-order predictions move the policy; predictions of an incomplete window count as negatives: warm-up
  (FR-DET-09) and, beyond it, every sample with fewer than `min_history` samples before it. The model was
  trained on full 60-sample windows; on the week-11 smoke test, 18 of 24 episodes opened 21-36 samples after a
  cold start, i.e. every restart raised false episodes (ADR-0019 point 9);
- episodeId = UUIDv5(instanceId, eventId of the opening sample): reprocessing the same records after a crash
  (at-least-once delivery) yields the same id, so the alerting service can de-duplicate;
- each record carries the top-3 explanation; CLOSED repeats the last one.
State is in memory: an episode open when the process stops is never CLOSED by this process (ADR-0019; the
alerting service resolves stale alerts).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

from telemetry_features.episodes import SPEC_POLICY, EpisodePolicy, EpisodeTracker
from telemetry_features.features import WINDOW

from .scorer import Scored, event_time_ms, explain

# fixed namespace of this platform's episode ids (uuid5 of "anomaly.episode.v1" in the URL namespace)
EPISODE_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://contracts.telemetry.local/anomaly.episode.v1")


def episode_id(instance_id: str, opening_event_id: str) -> str:
    return str(uuid.uuid5(EPISODE_NAMESPACE, f"{instance_id}/{opening_event_id}"))


@dataclass
class _Open:
    episode_id: str
    opened_at: str
    explanation: list[dict[str, Any]]


@dataclass
class EpisodeBook:
    policy: EpisodePolicy = SPEC_POLICY
    min_history: int = WINDOW - 1  # the episode policy listens from the first full window on
    _trackers: dict[str, EpisodeTracker] = field(default_factory=dict)
    _open: dict[str, _Open] = field(default_factory=dict)

    @property
    def open_count(self) -> int:
        return len(self._open)

    def update(self, event: dict[str, Any], scored: Scored, detected_at: str) -> dict[str, Any] | None:
        """The anomaly.episode.v1 record this prediction causes, or None."""
        if not scored.placement.in_order:
            return None
        instance = event["resource"]["instanceId"]
        tracker = self._trackers.get(instance)
        if tracker is None:
            tracker = self._trackers[instance] = EpisodeTracker(self.policy)
        warm = scored.prediction["warmup"] or scored.placement.history < self.min_history
        change = tracker.update(
            event_time_ms(event),
            positive=scored.positive and not warm,
            probability=0.0 if warm else scored.probability,
        )
        if change is None:
            return None
        if change == "OPENED":
            state = _Open(episode_id(instance, event["eventId"]), event["timestamp"], [])
            self._open[instance] = state
        else:
            state = self._open[instance]
        if change in ("OPENED", "UPDATED"):
            state.explanation = explain(scored.placement.window)
        if change == "CLOSED":
            del self._open[instance]
            episode = tracker.last_closed
        else:
            episode = tracker.current
        assert episode is not None  # noqa: S101 - the tracker just reported a change of this episode
        p = scored.prediction
        return {
            "episodeId": state.episode_id,
            "type": change,
            "subject": dict(event["resource"]),
            "openedAt": state.opened_at,
            "closedAt": event["timestamp"] if change == "CLOSED" else None,
            "peakProbability": round(float(episode.peak_probability), 6),
            "explanation": state.explanation,
            "model": {
                "modelVersion": p["modelVersion"],
                "featureSetVersion": p["featureSetVersion"],
                "threshold": p["threshold"],
            },
            "triggerEventId": event["eventId"],
            "eventTime": event["timestamp"],
            "samples": int(episode.samples),
            "detectedAt": detected_at,
        }
