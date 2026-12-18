"""Choice of the episode policy (spec 7.3: "parameters configurable") on the validation day, week 13.

The threshold rule of spec 9.5 (highest recall at precision >= 0.90) puts the operating point on the noisy
edge of the precision curve; with the default policy (3 of the last 5 positive) that noise opens short false
episodes (rc.1 on the validation day: 56 false alerts, 19.1 per 100 instance-days; ML-09 asks for 1.0). The
policy is part of the model's decision logic and is fitted where the threshold is (spec 9.3 fit scope:
training or validation data), by this fixed rule, written down before the test scoring (ADR-0021):

    the FIRST policy of CANDIDATES (ordered from least to most strict) whose validation false alerts are at
    most MAX_FALSE_ALERTS per 100 instance-days (half of ML-09, a margin for the step from validation to
    test), with incident recall >= MIN_INCIDENT_RECALL and a 10th-percentile lead time >= MIN_LEAD_P10_S;
    if none qualifies, the one with the fewest false alerts (reported as infeasible).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import numpy as np
import numpy.typing as npt
from telemetry_features.episodes import SPEC_POLICY, EpisodePolicy

from .evaluation import episode_metrics, episodes_by_instance, instance_days
from .steps import Split, warmup_mask

CLOSE_N = SPEC_POLICY.close_n  # closing is not tuned: none of the last 8 positive, as spec 7.3
CANDIDATES: tuple[EpisodePolicy, ...] = tuple(
    EpisodePolicy(k, n, CLOSE_N) for k, n in ((3, 5), (4, 5), (5, 5), (6, 8), (8, 10), (10, 12), (12, 15))
)
MAX_FALSE_ALERTS = 0.5  # per 100 instance-days
MIN_INCIDENT_RECALL = 0.95
MIN_LEAD_P10_S = 120.0


@dataclass
class PolicyChoice:
    policy: EpisodePolicy
    feasible: bool
    trace: list[dict[str, Any]]

    def manifest(self) -> dict[str, int]:
        """The manifest's `episodePolicy` (GET /v1/model of openapi/detection-api.yaml)."""
        return {"openK": self.policy.open_k, "openN": self.policy.open_n, "closeN": self.policy.close_n}


def qualifies(row: dict[str, Any]) -> bool:
    lead = row["lead_time_p10_s"]
    return bool(
        row["false_alerts_per_100_instance_days"] <= MAX_FALSE_ALERTS
        and row["incident_recall"] >= MIN_INCIDENT_RECALL
        and lead is not None
        and lead >= MIN_LEAD_P10_S
    )


def choose_policy(
    split: Split,
    prob: npt.NDArray[np.floating],
    threshold: float,
    candidates: tuple[EpisodePolicy, ...] = CANDIDATES,
) -> PolicyChoice:
    """Applies the rule of this module to the predictions of a validation split (warm-up rows negative, as in
    evaluation and serving)."""
    warm = warmup_mask(split.frame)
    pred = (prob >= threshold) & ~warm
    score = np.where(warm, 0.0, prob)
    days = instance_days(split.frame)
    trace: list[dict[str, Any]] = []
    for policy in candidates:
        eps = episodes_by_instance(split.frame, pred, score, policy)
        m = episode_metrics(eps, split.incidents, days, bootstrap=0)
        trace.append(
            {
                "policy": asdict(policy),
                "incident_recall": m.incident_recall,
                "lead_time_median_s": m.lead_time_median_s,
                "lead_time_p10_s": m.lead_time_p10_s,
                "false_alerts": m.false_alerts,
                "false_alerts_per_100_instance_days": m.false_alerts_per_100_instance_days,
            }
        )
    for policy, row in zip(candidates, trace, strict=True):
        if qualifies(row):
            return PolicyChoice(policy, True, trace)
    best = int(np.argmin([float(row["false_alerts_per_100_instance_days"]) for row in trace]))
    return PolicyChoice(candidates[best], False, trace)
