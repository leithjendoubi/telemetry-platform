"""Choice of the episode policy on the validation day (telemetry_ml.policies, week 13)."""

from __future__ import annotations

import numpy as np
import pandas as pd
from telemetry_features.episodes import EpisodePolicy
from test_evaluation import incident

from telemetry_ml.policies import CANDIDATES, choose_policy, qualifies
from telemetry_ml.steps import Split

STEP = 15_000
N = 2_000  # samples per instance (about 8 h)


def split_with(incident_failure_after: int) -> tuple[Split, np.ndarray]:
    """Instance a-01: a sustained incident (positives from sample 1000 to 1300). Instance b-01: noise only,
    a blip [1,0,1,0,1] (opens under 3 of 5) and a blip [1,1,0,1,1] (opens under 3 and 4 of 5)."""
    t = np.arange(N) * STEP
    frame = pd.DataFrame(
        {
            "instance_id": ["a-01"] * N + ["b-01"] * N,
            "t_ms": np.r_[t, t],
            "label": np.r_[np.isin(np.arange(N), np.arange(1000, 1300)), np.zeros(N, bool)].astype(np.int8),
            "label_excluded": np.zeros(2 * N, bool),
        }
    )
    prob = np.zeros(2 * N)
    prob[1000:1300] = 0.9
    prob[N + 300 : N + 305] = [0.9, 0, 0.9, 0, 0.9]
    prob[N + 700 : N + 705] = [0.9, 0.9, 0, 0.9, 0.9]
    inc = incident("S2-1", "a-01", int(t[998]), int(t[1000 + incident_failure_after]), int(t[1300]))
    return Split("val", frame, [inc]), prob


def test_least_strict_policy_without_false_alerts_is_chosen():
    split, prob = split_with(incident_failure_after=200)
    choice = choose_policy(split, prob, threshold=0.5)
    assert choice.feasible
    assert choice.policy == EpisodePolicy(5, 5, 8)  # 3/5 and 4/5 open on the noise
    assert [row["false_alerts"] for row in choice.trace[:3]] == [2, 1, 0]
    assert choice.manifest() == {"openK": 5, "openN": 5, "closeN": 8}
    assert len(choice.trace) == len(CANDIDATES)


def test_no_policy_qualifies_then_the_fewest_false_alerts_infeasible():
    # failure 6 samples (90 s) after the first positive: no policy keeps a 2-min lead time
    split, prob = split_with(incident_failure_after=6)
    choice = choose_policy(split, prob, threshold=0.5)
    assert not choice.feasible
    assert choice.trace[CANDIDATES.index(choice.policy)]["false_alerts"] == 0


def test_rule_limits():
    row = {
        "false_alerts_per_100_instance_days": 0.5,
        "incident_recall": 0.95,
        "lead_time_p10_s": 120.0,
    }
    assert qualifies(row)
    assert not qualifies({**row, "false_alerts_per_100_instance_days": 0.51})
    assert not qualifies({**row, "incident_recall": 0.94})
    assert not qualifies({**row, "lead_time_p10_s": 119.0})
    assert not qualifies({**row, "lead_time_p10_s": None})
