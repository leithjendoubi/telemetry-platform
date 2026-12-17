"""When and where incidents happen (spec 9.1), and the labels that follow from them (spec 9.2).

Determinism
-----------
The incidents whose onset falls on day d are a pure function of (seed, config, d), drawn for the whole fleet
at once. No incident lasts longer than a few hours, so the samples of day d can only be touched by incidents
of day d-1 and d. Two incidents never overlap on one instance (window = onset .. recovery + 10 min):

* inside one day, a candidate that overlaps an earlier candidate of the same day is dropped;
* a candidate of day d is also dropped if it overlaps a candidate of day d-1 that survived step 1.

Step 2 uses the day-before candidates after step 1 only (not after step 2), so the result never depends on
d-2, d-3, ...: any day can be generated alone, in any order, and gives the same incidents.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import numpy as np

from .config import SCENARIO_IDS, SERVICE_NAMES, FleetConfig
from .groundtruth import GRACE, RECOVERY_BUFFER, SCENARIOS

DAY_MS = 86_400_000
GRACE_MS = int(GRACE.total_seconds() * 1000)
BUFFER_MS = int(RECOVERY_BUFFER.total_seconds() * 1000)
_SALT_SCHEDULE, _SALT_GRAPH = 20, 21
_MINUTE_MS = 60_000


@dataclass(frozen=True)
class Window:
    """One affected instance of one incident. Times are epoch milliseconds.

    Phases: ramp [onset, peak) -> hold [peak, hold_end) -> recovery [hold_end, recovery) -> normal.
    `level` is the severity reached at the peak: 1.0 = breach (failure = peak), below 1 = self-healing.
    """

    service: int
    instance: int  # 0-based
    onset_ms: int
    peak_ms: int
    hold_end_ms: int
    recovery_ms: int
    level: float

    @property
    def failure_ms(self) -> int | None:
        return self.peak_ms if self.level >= 1.0 else None

    @property
    def blocked_until_ms(self) -> int:
        """End of the window no other incident may overlap on this instance (recovery + 10 min buffer)."""
        return self.recovery_ms + BUFFER_MS


@dataclass(frozen=True)
class Incident:
    incident_id: str
    scenario: str
    root_service: int
    self_healing: bool
    ramp_s: int
    latency_target_ms: float  # p95 latency at the breach
    error_target_pct: float  # error rate at the breach (scenarios that raise errors)
    shape: float  # 0..1, scenario-specific variety (saturation level, plateau height, ...)
    windows: tuple[Window, ...]

    def to_record(self, config: FleetConfig) -> dict:
        """The incidents.jsonl line (libs/telemetry-contracts/schemas/ground-truth-incident.1.0.json)."""
        failures = [w.failure_ms for w in self.windows if w.failure_ms is not None]
        return {
            "incidentId": self.incident_id,
            "scenario": self.scenario,
            "scenarioName": SCENARIOS[self.scenario].name,
            "serviceName": SERVICE_NAMES[self.root_service],
            "selfHealing": self.self_healing,
            "rampSeconds": self.ramp_s,
            "onset": iso(min(w.onset_ms for w in self.windows)),
            "failure": iso(min(failures)) if failures else None,
            "recovery": iso(max(w.recovery_ms for w in self.windows)),
            "instances": [
                {
                    "instanceId": f"{SERVICE_NAMES[w.service]}-{w.instance + 1:02d}",
                    "serviceName": SERVICE_NAMES[w.service],
                    "onset": iso(w.onset_ms),
                    "failure": None if w.failure_ms is None else iso(w.failure_ms),
                    "recovery": iso(w.recovery_ms),
                }
                for w in self.windows
            ],
        }


class Schedule:
    """Incidents of the fleet, day by day. Cheap: a day is a few hundred small objects."""

    def __init__(self, config: FleetConfig):
        self.config = config
        self.callers = _dependency_graph(config)
        self._candidates: dict[int, list[Incident]] = {}
        self._incidents: dict[int, list[Incident]] = {}
        self._injected: dict[int, list[Incident]] = {}  # live --inject (AT-05), by onset day

    # ------------------------------------------------------------------ public
    def incidents(self, day_number: int) -> list[Incident]:
        """Incidents with onset on this UTC day (epoch day number), sorted by onset then id."""
        if day_number not in self._incidents:
            previous = self._filtered_candidates(day_number - 1)
            busy = _occupancy(previous)
            kept = [inc for inc in self._filtered_candidates(day_number) if not _conflicts(inc, busy)]
            # injected incidents win: drawn ones that would overlap them on the same instance are dropped
            injected = _occupancy(
                [*self._injected.get(day_number, []), *self._injected.get(day_number + 1, [])]
            )
            kept = [inc for inc in kept if not _conflicts(inc, injected)]
            kept.extend(self._injected.get(day_number, []))
            kept.sort(key=lambda i: (min(w.onset_ms for w in i.windows), i.incident_id))
            self._incidents[day_number] = kept
        return self._incidents[day_number]

    def windows_for(self, service: int, day_number: int) -> list[tuple[Incident, Window]]:
        """Windows on this service that touch the day (incl. the 10-min buffer), from day-1 and day."""
        start, end = day_number * DAY_MS, (day_number + 1) * DAY_MS
        found = []
        for day in (day_number - 1, day_number):
            for inc in self.incidents(day):
                for w in inc.windows:
                    if w.service == service and w.onset_ms < end and w.blocked_until_ms >= start:
                        found.append((inc, w))
        return found

    def labels(self, service: int, day_number: int, ts_ms: np.ndarray) -> Labels:
        """Ground-truth columns of spec 9.2 for a (instances, steps) array of sampling times."""
        shape = ts_ms.shape
        labels = Labels(
            label=np.zeros(shape, dtype=np.int8),
            excluded=np.zeros(shape, dtype=bool),
            scenario=np.full(shape, "", dtype=object),
            incident_id=np.full(shape, "", dtype=object),
        )
        for inc, w in self.windows_for(service, day_number):
            t = ts_ms[w.instance]
            inside = (t >= w.onset_ms) & (t <= w.blocked_until_ms)
            positive = (t >= w.onset_ms + GRACE_MS) & (t <= w.recovery_ms)
            labels.label[w.instance, positive] = 1
            labels.excluded[w.instance, inside & ~positive] = True
            labels.scenario[w.instance, inside] = inc.scenario
            labels.incident_id[w.instance, inside] = inc.incident_id
        return labels

    def inject(
        self,
        scenario: str,
        service: int,
        instance: int,
        onset_ms: int,
        ramp_s: int,
        hold_s: int,
        recovery_s: int,
    ) -> Incident:
        """Adds one non-self-healing incident at a chosen place and time (live --inject, AT-05).

        It replaces any drawn incident that would overlap it on that instance. Its id ends in 9001, 9002, ...
        (drawn incidents of a day stay far below 9000). Call it before the affected days are generated: days
        are cached by the model.
        """
        if scenario not in SCENARIOS or scenario == "S7":
            raise ValueError(f"cannot inject {scenario!r}: one of S1..S6")
        spec = SCENARIOS[scenario]
        if not spec.ramp_min_s <= ramp_s <= spec.ramp_max_s:
            raise ValueError(
                f"{scenario} ramps take {spec.ramp_min_s // 60}..{spec.ramp_max_s // 60} minutes"
            )
        if not 0 <= service < self.config.services or not 0 <= instance < self.config.instances_per_service:
            raise ValueError("no such instance in this fleet")
        day = onset_ms // DAY_MS
        peak = onset_ms + ramp_s * 1000
        window = Window(
            service=service,
            instance=instance,
            onset_ms=onset_ms,
            peak_ms=peak,
            hold_end_ms=peak + hold_s * 1000,
            recovery_ms=peak + (hold_s + recovery_s) * 1000,
            level=1.0,
        )
        day_tag = datetime.fromtimestamp(day * 86_400, tz=UTC).strftime("%Y%m%d")
        sequence = 9001 + sum(len(v) for v in self._injected.values())
        incident = Incident(
            incident_id=f"{scenario}-{day_tag}-{sequence:04d}",
            scenario=scenario,
            root_service=service,
            self_healing=False,
            ramp_s=ramp_s,
            latency_target_ms=1_450.0,
            error_target_pct=9.5,
            shape=0.5,
            windows=(window,),
        )
        self._injected.setdefault(day, []).append(incident)
        self._incidents.clear()
        return incident

    # ------------------------------------------------------------------ drawing
    def _filtered_candidates(self, day_number: int) -> list[Incident]:
        if day_number not in self._candidates:
            kept: list[Incident] = []
            busy: dict[tuple[int, int], list[tuple[int, int]]] = {}
            for inc in self._draw(day_number):
                if not _conflicts(inc, busy):
                    kept.append(inc)
                    _occupy(inc, busy)
            self._candidates[day_number] = kept
        return self._candidates[day_number]

    def _draw(self, day_number: int) -> list[Incident]:
        cfg, sc = self.config, self.config.scenarios
        if sc.incidents_per_day <= 0:
            return []
        rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, _SALT_SCHEDULE, day_number]))
        ids = [s for s in SCENARIO_IDS if sc.weights.get(s, 0.0) > 0]
        if cfg.services < sc.cascade_services[0]:
            ids = [s for s in ids if s != "S7"]  # a cascade needs at least 2 services
        if not ids:
            return []
        weights = np.array([sc.weights[s] for s in ids], dtype=float)
        weights /= weights.sum()
        interval_ms = cfg.interval_seconds * 1000
        day_tag = datetime.fromtimestamp(day_number * 86_400, tz=UTC).strftime("%Y%m%d")

        incidents = []
        for k in range(int(rng.poisson(sc.incidents_per_day))):
            scenario = ids[int(rng.choice(len(ids), p=weights))]
            spec = SCENARIOS[scenario]
            onset = day_number * DAY_MS + int(rng.integers(0, cfg.steps_per_day)) * interval_ms
            ramp_s = _round_to(rng.uniform(spec.ramp_min_s, spec.ramp_max_s), cfg.interval_seconds)
            healing = bool(rng.random() < sc.self_healing_share)
            level = float(rng.uniform(0.4, 0.7)) if healing else 1.0
            hold_ms = _minutes(rng, sc.hold_minutes) * (0.3 if healing else 1.0)
            recovery_ms = _minutes(rng, sc.recovery_minutes)
            latency_target = float(rng.uniform(1_300.0, 1_600.0))
            error_target = float(rng.uniform(7.0, 12.0))
            shape = float(rng.random())

            if scenario == "S7":
                placements = self._cascade(rng, onset)
            else:
                service = int(rng.integers(0, cfg.services))
                placements = [(service, int(rng.integers(0, cfg.instances_per_service)), onset)]
            windows = tuple(
                Window(
                    service=s,
                    instance=i,
                    onset_ms=o,
                    peak_ms=o + ramp_s * 1000,
                    hold_end_ms=o + ramp_s * 1000 + int(hold_ms),
                    recovery_ms=o + ramp_s * 1000 + int(hold_ms) + int(recovery_ms),
                    level=level,
                )
                for s, i, o in placements
            )
            incidents.append(
                Incident(
                    incident_id=f"{scenario}-{day_tag}-{k:04d}",
                    scenario=scenario,
                    root_service=placements[0][0],
                    self_healing=healing,
                    ramp_s=ramp_s,
                    latency_target_ms=latency_target,
                    error_target_pct=error_target,
                    shape=shape,
                    windows=windows,
                )
            )
        return incidents

    def _cascade(self, rng: np.random.Generator, onset: int) -> list[tuple[int, int, int]]:
        """S7: the root service slows down; its callers follow, each hop after a lag (spec 9.1)."""
        cfg, sc = self.config, self.config.scenarios
        n_services = int(rng.integers(sc.cascade_services[0], min(sc.cascade_services[1], cfg.services) + 1))
        chain = [int(rng.integers(0, cfg.services))]
        while len(chain) < n_services:
            options = [c for c in self.callers[chain[-1]] if c not in chain]
            if not options:
                options = [s for s in range(cfg.services) if s not in chain]
            chain.append(int(options[int(rng.integers(0, len(options)))]))
        placements = []
        lag = 0
        for hop, service in enumerate(chain):
            if hop:
                lag += int(_minutes(rng, sc.cascade_lag_minutes))
            for inst in range(cfg.instances_per_service):
                jitter = (
                    int(rng.integers(0, 4)) * cfg.interval_seconds * 1000
                )  # instances are not in lockstep
                placements.append((service, inst, onset + lag + jitter))
        return placements


@dataclass
class Labels:
    label: np.ndarray  # int8, 1 = positive (spec 9.2)
    excluded: np.ndarray  # bool, grace zone or recovery buffer
    scenario: np.ndarray  # object (str)
    incident_id: np.ndarray  # object (str)


# ====================================================================== helpers
def _dependency_graph(config: FleetConfig) -> list[list[int]]:
    """For every service, up to 3 services that call it (fixed per seed). S7 follows these edges."""
    rng = np.random.default_rng(np.random.SeedSequence([config.seed, _SALT_GRAPH]))
    graph = []
    for s in range(config.services):
        others = [o for o in range(config.services) if o != s]
        size = min(3, len(others))
        graph.append([int(x) for x in rng.choice(others, size=size, replace=False)] if size else [])
    return graph


def _minutes(rng: np.random.Generator, bounds: tuple[float, float]) -> float:
    return float(rng.uniform(bounds[0], bounds[1])) * _MINUTE_MS


def _round_to(seconds: float, step: int) -> int:
    return round(seconds / step) * step


def _occupancy(incidents: list[Incident]) -> dict[tuple[int, int], list[tuple[int, int]]]:
    busy: dict[tuple[int, int], list[tuple[int, int]]] = {}
    for inc in incidents:
        _occupy(inc, busy)
    return busy


def _occupy(inc: Incident, busy: dict[tuple[int, int], list[tuple[int, int]]]) -> None:
    for w in inc.windows:
        busy.setdefault((w.service, w.instance), []).append((w.onset_ms, w.blocked_until_ms))


def _conflicts(inc: Incident, busy: dict[tuple[int, int], list[tuple[int, int]]]) -> bool:
    for w in inc.windows:
        for start, end in busy.get((w.service, w.instance), ()):
            if w.onset_ms <= end and start <= w.blocked_until_ms:
                return True
    return False


def iso(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms // 1000, tz=UTC)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{ts_ms % 1000:03d}Z"
