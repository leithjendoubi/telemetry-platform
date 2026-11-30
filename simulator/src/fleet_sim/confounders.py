"""Benign confounders B1-B3 of spec 9.1: events that look like faults but are labelled normal.

B1 traffic spike       all instances of a service get 2x-5x requests, with proportional CPU and network;
                       latency and errors do not move (exactly what fools static CPU rules).
B2 rolling deployment  the instances of a service restart one after the other: memory resets and climbs
                       back, a brief error blip (below the SLO), a dip in requests and threads.
B3 nightly batch job   the same few instances of some services, every night at about the same time:
                       disk and CPU bursts.
(B4, seasonality and per-service baselines, is the base model; B5, delivery noise, is in model.py.)

Like incidents, episodes are a pure function of (seed, config, day) and an episode of day d-1 may run into
day d. Confounders are applied before incidents, so an incident during a traffic spike starts from the spiked
values. The `scenario` label column shows B1-B3 only where no incident is tagged.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np

from .schedule import DAY_MS

if TYPE_CHECKING:
    from .config import FleetConfig
    from .model import ServiceProfile
    from .schedule import Labels

_SALT_B1, _SALT_B2, _SALT_B3, _SALT_B3_DAY = 30, 31, 32, 33
_MINUTE_MS = 60_000
RESTART_BLIP_MS = (
    30_000  # B2: errors and requests are disturbed for 30 s (2 samples), below the 60 s SLO rule
)
MEMORY_REFILL_MS = 15 * _MINUTE_MS  # B2: memory climbs back to its usual level within 15 min


@dataclass(frozen=True)
class Episode:
    kind: str  # "B1", "B2", "B3"
    service: int
    instances: tuple[int, ...]
    start_ms: int
    end_ms: int  # end of the visible effect
    intensity: float  # B1: request factor; B3: disk factor
    step_ms: int = 0  # B2: time between two instance restarts

    def restart_ms(self, instance: int) -> int:
        """B2: when this instance restarts."""
        return self.start_ms + self.instances.index(instance) * self.step_ms


class ConfounderSchedule:
    def __init__(self, config: FleetConfig):
        self.config = config
        self._days: dict[int, list[Episode]] = {}
        self._batch_jobs = self._batch_job_plan()

    def episodes(self, day_number: int) -> list[Episode]:
        """Episodes starting on this UTC day."""
        if day_number not in self._days:
            self._days[day_number] = [
                *self._spikes(day_number),
                *self._deployments(day_number),
                *self._nightly_jobs(day_number),
            ]
        return self._days[day_number]

    def episodes_for(self, service: int, day_number: int) -> list[Episode]:
        start, end = day_number * DAY_MS, (day_number + 1) * DAY_MS
        return [
            e
            for d in (day_number - 1, day_number)
            for e in self.episodes(d)
            if e.service == service and e.start_ms < end and e.end_ms >= start
        ]

    # ------------------------------------------------------------------ drawing
    def _spikes(self, day: int) -> list[Episode]:
        cfg, c = self.config, self.config.confounders
        if c.traffic_spikes_per_day <= 0:
            return []
        rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, _SALT_B1, day]))
        out = []
        for _ in range(int(rng.poisson(c.traffic_spikes_per_day))):
            service = int(rng.integers(0, cfg.services))
            start = day * DAY_MS + int(rng.integers(0, DAY_MS))
            length = int(rng.uniform(*c.traffic_spike_minutes) * _MINUTE_MS)
            factor = float(rng.uniform(*c.traffic_spike_factor))
            instances = tuple(range(cfg.instances_per_service))
            out.append(Episode("B1", service, instances, start, start + length, factor))
        return out

    def _deployments(self, day: int) -> list[Episode]:
        cfg, c = self.config, self.config.confounders
        if c.deployments_per_day <= 0:
            return []
        rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, _SALT_B2, day]))
        out = []
        for _ in range(int(rng.poisson(c.deployments_per_day))):
            service = int(rng.integers(0, cfg.services))
            start = day * DAY_MS + int(rng.integers(0, DAY_MS))
            step = int(rng.uniform(*c.deployment_minutes_per_instance) * _MINUTE_MS)
            order = tuple(int(i) for i in rng.permutation(cfg.instances_per_service))
            end = start + (len(order) - 1) * step + MEMORY_REFILL_MS
            out.append(Episode("B2", service, order, start, end, 1.0, step))
        return out

    def _batch_job_plan(self) -> list[tuple[int, tuple[int, ...], float, float, float]]:
        """B3 is periodic: fixed per seed are the services, their instances, start hour, length and load."""
        cfg, c = self.config, self.config.confounders
        count = round(c.batch_job_service_share * cfg.services)
        if count == 0:
            return []
        rng = np.random.default_rng(np.random.SeedSequence([cfg.seed, _SALT_B3]))
        plan = []
        for service in sorted(int(s) for s in rng.choice(cfg.services, size=count, replace=False)):
            k = int(rng.integers(1, min(3, cfg.instances_per_service) + 1))
            instances = tuple(sorted(int(i) for i in rng.choice(cfg.instances_per_service, k, replace=False)))
            hour = float(rng.uniform(*c.batch_job_hours_utc))
            minutes = float(rng.uniform(*c.batch_job_minutes))
            disk_factor = float(rng.uniform(5.0, 20.0))
            plan.append((service, instances, hour, minutes, disk_factor))
        return plan

    def _nightly_jobs(self, day: int) -> list[Episode]:
        if not self._batch_jobs:
            return []
        rng = np.random.default_rng(np.random.SeedSequence([self.config.seed, _SALT_B3_DAY, day]))
        out = []
        for service, instances, hour, minutes, disk_factor in self._batch_jobs:
            start = day * DAY_MS + int(hour * 3_600_000) + int(rng.integers(-10, 11)) * _MINUTE_MS
            length = int(minutes * float(rng.uniform(0.8, 1.2)) * _MINUTE_MS)
            out.append(Episode("B3", service, instances, start, start + length, disk_factor))
        return out


# ====================================================================== effects
def apply_confounders(
    raw: dict[str, np.ndarray], ts_ms: np.ndarray, profile: ServiceProfile, episodes: list[Episode]
) -> None:
    for e in episodes:
        for inst in e.instances:
            t = ts_ms[inst].astype(float)
            if e.kind == "B1":
                _spike(raw, inst, t, e, profile)
            elif e.kind == "B2":
                _restart(raw, inst, t, e.restart_ms(inst), profile)
            else:
                _batch_job(raw, inst, t, e)


def _trapezoid(t: np.ndarray, start: int, end: int, edge: float = 0.2) -> np.ndarray:
    """0 outside [start, end), rising over the first `edge` share, flat, falling over the last."""
    x = (t - start) / max(1, end - start)
    up = np.clip(x / edge, 0.0, 1.0)
    down = np.clip((1.0 - x) / edge, 0.0, 1.0)
    return np.where((x >= 0.0) & (x < 1.0), np.minimum(up, down), 0.0)


def _spike(raw: dict[str, np.ndarray], i: int, t: np.ndarray, e: Episode, p: ServiceProfile) -> None:
    shape = _trapezoid(t, e.start_ms, e.end_ms)
    m = 1.0 + (e.intensity - 1.0) * shape  # request multiplier
    for key in ("rps", "net_rx", "net_tx"):
        raw[key][i] = raw[key][i] * m
    raw["cpu"][i] = np.minimum(p.cpu_base + (raw["cpu"][i] - p.cpu_base) * m, 97.0)  # proportional CPU
    raw["threads"][i] = raw["threads"][i] + 0.3 * p.threads_extra * (m - 1.0)
    raw["gc"][i] = raw["gc"][i] * (1.0 + 0.2 * (m - 1.0))
    # latency and errors stay as they are: the service has the capacity (spec 9.1 B1)


def _restart(raw: dict[str, np.ndarray], i: int, t: np.ndarray, at: int, p: ServiceProfile) -> None:
    blip = (t >= at) & (t < at + RESTART_BLIP_MS)
    refill = (t >= at) & (t < at + MEMORY_REFILL_MS)
    w = np.clip((t - at) / MEMORY_REFILL_MS, 0.0, 1.0)  # 0 right after the restart, 1 when settled
    raw["mem_ratio"][i] = np.where(refill, (1.0 - w) * 0.25 + w * raw["mem_ratio"][i], raw["mem_ratio"][i])
    raw["gc"][i] = np.where(refill, raw["gc"][i] * (0.3 + 0.7 * w), raw["gc"][i])
    raw["error"][i] = np.where(blip, np.maximum(raw["error"][i], 2.5), raw["error"][i])  # brief, below 5 %
    raw["latency"][i] = np.where(blip, raw["latency"][i] * 1.3, raw["latency"][i])  # cold caches
    for key in ("rps", "net_rx", "net_tx"):
        raw[key][i] = np.where(blip, raw[key][i] * 0.5, raw[key][i])
    raw["threads"][i] = np.where(blip, p.threads_base * 0.6, raw["threads"][i])


def _batch_job(raw: dict[str, np.ndarray], i: int, t: np.ndarray, e: Episode) -> None:
    shape = _trapezoid(t, e.start_ms, e.end_ms, edge=0.1)
    raw["disk_r"][i] = raw["disk_r"][i] * (1.0 + (e.intensity - 1.0) * shape)
    raw["disk_w"][i] = raw["disk_w"][i] * (1.0 + (e.intensity - 1.0) * shape)
    raw["cpu"][i] = raw["cpu"][i] + (10.0 + e.intensity) * shape  # 15-30 CPU points at the plateau


def label_confounders(labels: Labels, ts_ms: np.ndarray, episodes: list[Episode]) -> None:
    """Tag B1-B3 in the `scenario` column where no incident is tagged. `label` stays 0 (benign)."""
    for e in episodes:
        for inst in e.instances:
            t = ts_ms[inst]
            if e.kind == "B2":
                at = e.restart_ms(inst)
                inside = (t >= at) & (t < at + MEMORY_REFILL_MS)
            else:
                inside = (t >= e.start_ms) & (t < e.end_ms)
            free = inside & (labels.scenario[inst] == "")
            labels.scenario[inst, free] = e.kind
