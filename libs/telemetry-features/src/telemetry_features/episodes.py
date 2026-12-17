"""Anomaly-episode logic with hysteresis (spec 7.3, FR-DET-04): the EpisodePolicy domain service.

An episode OPENS when at least `open_k` of the last `open_n` predictions are positive, and CLOSES when none
of the last `close_n` predictions is positive (spec defaults 3 of 5, and 8). One open episode per instance.

Two implementations of the same rule, kept identical by a parity test:
- `EpisodeTracker`: online, one prediction at a time per instance (detection service, week 11);
- `episodes_offline`: vectorised over a whole time-ordered series of one instance (evaluation harness,
  training).
Warm-up predictions (FR-DET-09) must be passed as negatives: a cold window says nothing about the instance.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

import numpy as np
import numpy.typing as npt


@dataclass(frozen=True)
class EpisodePolicy:
    open_k: int = 3
    open_n: int = 5
    close_n: int = 8

    def __post_init__(self) -> None:
        if not (1 <= self.open_k <= self.open_n) or self.close_n < 1:
            raise ValueError(f"invalid episode policy {self}")


SPEC_POLICY = EpisodePolicy()


@dataclass
class Episode:
    """One episode of one instance. Times are epoch milliseconds of the samples that opened/closed it;
    `close_ms` is None while it is open. `open_index`/`close_index` are sample positions (offline only)."""

    open_ms: int
    close_ms: int | None = None
    peak_probability: float = 0.0
    open_index: int = -1
    close_index: int = -1
    samples: int = 0


@dataclass
class EpisodeTracker:
    """Online episode state of ONE instance. `update` returns "OPENED", "UPDATED" (new peak probability),
    "CLOSED" or None. After "CLOSED" the finished episode is in `last_closed`; the tracker is free again."""

    policy: EpisodePolicy = SPEC_POLICY
    current: Episode | None = None
    last_closed: Episode | None = None
    _recent: deque[bool] = field(default_factory=deque)

    def update(self, time_ms: int, positive: bool, probability: float) -> str | None:
        size = max(self.policy.open_n, self.policy.close_n)
        self._recent.append(bool(positive))
        while len(self._recent) > size:
            self._recent.popleft()
        recent = list(self._recent)
        if self.current is None:
            if sum(recent[-self.policy.open_n :]) >= self.policy.open_k:
                self.current = Episode(open_ms=time_ms, peak_probability=probability, samples=1)
                return "OPENED"
            return None
        episode = self.current
        episode.samples += 1
        new_peak = probability > episode.peak_probability
        if new_peak:
            episode.peak_probability = probability
        if not any(recent[-self.policy.close_n :]):
            episode.close_ms = time_ms
            self.last_closed, self.current = episode, None
            return "CLOSED"
        return "UPDATED" if new_peak else None


def _rolling_sum(x: npt.NDArray[np.int32], n: int) -> npt.NDArray[np.int32]:
    """Sum of the last n values including the current one (fewer at the start)."""
    c = np.cumsum(x, dtype=np.int64)
    out = c.copy()
    out[n:] = c[n:] - c[:-n]
    return out.astype(np.int32)


def episodes_offline(
    times_ms: npt.NDArray[np.int64],
    positive: npt.NDArray[np.bool_],
    probability: npt.NDArray[np.floating] | None = None,
    policy: EpisodePolicy = SPEC_POLICY,
) -> list[Episode]:
    """All episodes of one instance's time-ordered predictions; an episode still open at the end has
    close_ms None. Same result as feeding the samples one by one to an EpisodeTracker."""
    n = len(times_ms)
    if n == 0:
        return []
    pos = positive.astype(np.int32)
    can_open = np.flatnonzero(_rolling_sum(pos, policy.open_n) >= policy.open_k)
    can_close = np.flatnonzero(_rolling_sum(pos, policy.close_n) == 0)
    prob = np.zeros(n) if probability is None else np.asarray(probability, dtype=np.float64)
    episodes: list[Episode] = []
    start = 0
    while True:
        k = int(np.searchsorted(can_open, start))
        if k >= len(can_open):
            return episodes
        i = int(can_open[k])
        m = int(np.searchsorted(can_close, i + 1))  # the opening sample itself cannot close the episode
        j = int(can_close[m]) if m < len(can_close) else -1
        last = j if j >= 0 else n - 1
        episodes.append(
            Episode(
                open_ms=int(times_ms[i]),
                close_ms=int(times_ms[j]) if j >= 0 else None,
                peak_probability=float(prob[i : last + 1].max()),
                open_index=i,
                close_index=j,
                samples=last - i + 1,
            )
        )
        if j < 0:
            return episodes
        start = j + 1
