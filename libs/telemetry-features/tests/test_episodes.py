"""Episode policy of spec 7.3: exact open/close points, and online = offline on random series."""

from __future__ import annotations

import numpy as np
import pytest

from telemetry_features.episodes import Episode, EpisodePolicy, EpisodeTracker, episodes_offline

STEP = 15_000
SPEC = EpisodePolicy()


def online(preds: list[int], probs: list[float] | None = None, policy: EpisodePolicy = SPEC):
    tracker = EpisodeTracker(policy)
    done: list[Episode] = []
    events = []
    for i, p in enumerate(preds):
        event = tracker.update(i * STEP, bool(p), probs[i] if probs else 0.0)
        events.append(event)
        if event == "CLOSED":
            assert tracker.last_closed is not None
            done.append(tracker.last_closed)
    if tracker.current is not None:
        done.append(tracker.current)
    return done, events


def offline(preds: list[int], probs: list[float] | None = None, policy: EpisodePolicy = SPEC):
    times = np.arange(len(preds), dtype=np.int64) * STEP
    return episodes_offline(
        times, np.array(preds, dtype=bool), None if probs is None else np.array(probs), policy
    )


def test_opens_on_the_third_positive_of_five_and_closes_after_eight_negatives():
    preds = [0, 1, 0, 1, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]
    #        0  1  2  3  4  5: third positive within samples 1..5 -> opens at 5
    eps = offline(preds)
    assert len(eps) == 1
    assert eps[0].open_ms == 5 * STEP
    # last positive at 7; samples 8..15 are the first 8 negatives -> closes at 15
    assert eps[0].close_ms == 15 * STEP
    assert eps[0].samples == 11


def test_two_positives_in_five_never_open():
    preds = [1, 1, 0, 0, 0, 1, 1, 0, 0, 0] * 5
    assert offline(preds) == []
    assert online(preds)[0] == []


def test_short_gaps_keep_one_episode_open():
    preds = [1, 1, 1] + [0] * 7 + [1] + [0] * 8
    eps = offline(preds)
    assert len(eps) == 1, "7 negatives do not close it"
    assert eps[0].close_ms == (11 + 7) * STEP


def test_open_at_the_end_has_no_close():
    eps = offline([0, 0, 1, 1, 1, 0])
    assert len(eps) == 1
    assert eps[0].close_ms is None
    assert eps[0].close_index == -1


def test_online_events_and_peak():
    probs = [0.9, 0.95, 0.92, 0.99, 0.1] + [0.1] * 8
    preds = [1, 1, 1, 1, 0] + [0] * 8
    done, events = online(preds, probs)
    assert events[2] == "OPENED"
    assert events[3] == "UPDATED"  # new peak 0.99
    assert events[4] is None
    assert events[11] == "CLOSED"
    assert done[0].peak_probability == pytest.approx(0.99)


@pytest.mark.parametrize("seed", range(40))
@pytest.mark.parametrize("policy", [EpisodePolicy(), EpisodePolicy(1, 1, 8), EpisodePolicy(2, 4, 3)])
def test_online_equals_offline_on_random_series(seed, policy):
    rng = np.random.default_rng(seed)
    n = int(rng.integers(1, 400))
    rate = rng.choice([0.05, 0.3, 0.6])
    preds = (rng.random(n) < rate).astype(int).tolist()
    probs = rng.random(n).tolist()
    on, _ = online(preds, probs, policy)
    off = offline(preds, probs, policy)

    def shape(eps: list[Episode]) -> list[tuple[int, int | None, int]]:
        return [(e.open_ms, e.close_ms, e.samples) for e in eps]

    assert shape(on) == shape(off)
    assert [e.peak_probability for e in on] == pytest.approx([e.peak_probability for e in off])


def test_invalid_policy_is_refused():
    with pytest.raises(ValueError):
        EpisodePolicy(open_k=6, open_n=5)
    with pytest.raises(ValueError):
        EpisodePolicy(close_n=0)


def test_empty_series():
    assert episodes_offline(np.array([], dtype=np.int64), np.array([], dtype=bool)) == []
