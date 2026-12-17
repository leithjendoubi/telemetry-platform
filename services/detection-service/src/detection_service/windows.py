"""WindowStore: the in-memory InstanceHealthWindow of spec 7.3 (FR-DET-01, FR-DET-09).

Per instance, at most WINDOW (60) samples with strictly increasing timestamps.
- An in-order sample (newer than the last one) is appended. A gap of more than MAX_GAP_MS (5 min) before it
  starts the window again: after a restart, a rebalance or an agent outage the old samples describe another
  situation (cold start).
- A late or duplicate sample (not newer than the last one) is NOT stored: it is scored on a temporary window
  of the stored samples older than it plus itself, so its features stay causal, and it is flagged
  `in_order=False` so it never moves the episode policy (spec 7.3: "dropped and counted").
- warm-up (FR-DET-09): a sample with fewer than WARMUP_EVENTS samples before it in its window is warm-up,
  i.e. the first 20 events of an instance after a cold start. `history` (samples before it in its window) lets
  the episode policy wait longer than that (ADR-0019 point 9: full windows only).
The store forgets the least recently seen instance beyond `max_instances` (bounded memory).
"""

from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass, field

from telemetry_features.features import F64, WINDOW, window_from_samples

WARMUP_EVENTS = 20
MAX_GAP_MS = 5 * 60_000


@dataclass
class _Instance:
    samples: deque[dict[str, float]] = field(default_factory=lambda: deque(maxlen=WINDOW))
    times: deque[int] = field(default_factory=lambda: deque(maxlen=WINDOW))


@dataclass(frozen=True)
class Placement:
    """Where one sample landed: its right-aligned (1, WINDOW) window and its flags."""

    window: tuple[dict[str, F64], F64]
    history: int  # samples before this one in its window (0 .. WINDOW)
    warmup: bool
    in_order: bool
    cold_start: bool


class WindowStore:
    def __init__(self, max_instances: int = 10_000) -> None:
        self.max_instances = max_instances
        self._instances: OrderedDict[str, _Instance] = OrderedDict()
        self.out_of_order = 0
        self.cold_starts = 0

    def __len__(self) -> int:
        return len(self._instances)

    def place(self, instance_id: str, time_ms: int, sample: dict[str, float]) -> Placement:
        state = self._instances.get(instance_id)
        cold = state is None
        if state is None:
            state = _Instance()
            self._instances[instance_id] = state
            while len(self._instances) > self.max_instances:
                self._instances.popitem(last=False)
        else:
            self._instances.move_to_end(instance_id)

        if state.times and time_ms <= state.times[-1]:
            self.out_of_order += 1
            older = [i for i, t in enumerate(state.times) if t < time_ms]
            samples = [state.samples[i] for i in older] + [sample]
            times = [state.times[i] for i in older] + [time_ms]
            window = window_from_samples(samples, times)
            return Placement(
                window, len(older), warmup=len(older) < WARMUP_EVENTS, in_order=False, cold_start=False
            )

        if state.times and time_ms - state.times[-1] > MAX_GAP_MS:
            state.samples.clear()
            state.times.clear()
            cold = True
        if cold:
            self.cold_starts += 1
        before = len(state.times)
        state.samples.append(sample)
        state.times.append(time_ms)
        window = window_from_samples(state.samples, state.times)
        return Placement(window, before, warmup=before < WARMUP_EVENTS, in_order=True, cold_start=cold)
