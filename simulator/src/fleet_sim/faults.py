"""Metric signatures of the fault scenarios S1-S7 (spec 9.1), applied on top of the normal fleet.

How an incident unfolds on one instance (times in schedule.Window):

    onset ----- ramp -----> peak ---- hold ----> hold_end ---- recovery ----> recovery
    p:  0 ...gradually... level      level              level ... back to ... 0

`p` is the progress, `level` = 1 for an incident that fails, 0.4-0.7 for a self-healing one.

The SLO breach (p95 latency > 1,000 ms or errors > 5 % for 60 s, spec 9.1) must begin AT the failure time
that the ground truth records. So during the ramp, latency and errors only climb towards values just below
the thresholds ("pre" targets: 900 ms, 4 %); the system tips over at `peak` (hold phase: the incident's
latency target 1,300-1,600 ms, error target 7-12 %) and comes back during recovery. A self-healing
incident never leaves the "pre" curve and never breaches. S1 fails by memory instead: the ratio reaches
0.978 exactly at `peak` (OOM), then the instance restarts (memory drops, errors and latency spike).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    from .model import ServiceProfile
    from .schedule import Incident, Window

RAMP, HOLD, RECOVERY = 1, 2, 3
LATENCY_PRE_MS = 900.0  # highest p95 latency before the breach (SLO: 1,000 ms)
ERROR_PRE_PCT = 4.0  # highest error rate before the breach (SLO: 5 %)
OOM_RATIO = 0.978  # S1 failure: memory ratio >= 0.97 (spec 9.1)

Row = dict[str, np.ndarray]


def apply_incidents(
    raw: dict[str, np.ndarray],
    ts_ms: np.ndarray,
    profile: ServiceProfile,
    found: list[tuple[Incident, Window]],
) -> None:
    """Changes `raw` (arrays of shape (instances, steps)) in place for every window of this service-day."""
    for inc, w in found:
        t = ts_ms[w.instance]
        sel = (t >= w.onset_ms) & (t < w.recovery_ms)
        if not sel.any():
            continue
        p, phase = progress(t[sel], w)
        row = {key: values[w.instance, sel].astype(float) for key, values in raw.items()}
        Effect(row, p, phase, inc, profile, failing=w.level >= 1.0).run()
        for key, values in row.items():
            raw[key][w.instance, sel] = values


def progress(t: np.ndarray, w: Window) -> tuple[np.ndarray, np.ndarray]:
    """Progress p (0..level) and phase (RAMP, HOLD, RECOVERY) for sampling times inside [onset, recovery)."""
    t = t.astype(float)
    phase = np.where(t < w.peak_ms, RAMP, np.where(t < w.hold_end_ms, HOLD, RECOVERY))
    ramp = (t - w.onset_ms) / max(1, w.peak_ms - w.onset_ms)
    back = (w.recovery_ms - t) / max(1, w.recovery_ms - w.hold_end_ms)
    p = w.level * np.where(phase == RAMP, ramp, np.where(phase == HOLD, 1.0, back))
    return np.clip(p, 0.0, 1.0), phase


class Effect:
    """One incident on one instance. Each scenario method edits `self.row` (unrounded metric arrays)."""

    def __init__(
        self,
        row: Row,
        p: np.ndarray,
        phase: np.ndarray,
        inc: Incident,
        profile: ServiceProfile,
        failing: bool,
    ):
        self.row, self.p, self.phase, self.inc, self.profile, self.failing = (
            row,
            p,
            phase,
            inc,
            profile,
            failing,
        )
        # after the tipping point: hold, and the recovery that follows it (only for incidents that fail)
        self.broken = (phase != RAMP) if failing else np.zeros_like(p, dtype=bool)
        self.lat_base = profile.lat_base_ms * 1.1  # typical p95 latency of this service without incident
        self.err_base = profile.err_base_pct

    def run(self) -> None:
        SIGNATURES[self.inc.scenario](self)

    # ------------------------------------------------------------------ building blocks
    def drive(self, key: str, base: float, pre: float, peak: float, power: float = 2.0) -> None:
        """Before the breach climb towards `pre` (below the SLO); after it, jump to `peak` and come back."""
        x, p = self.row[key], self.p
        before = x + (pre - base) * p**power
        after = x + (peak - base) * p**power
        self.row[key] = np.where(self.broken, after, before)

    def latency(self, power: float = 2.0) -> None:
        self.drive("latency", self.lat_base, LATENCY_PRE_MS, self.inc.latency_target_ms, power)

    def errors(self, power: float = 2.0) -> None:
        self.drive("error", self.err_base, ERROR_PRE_PCT, self.inc.error_target_pct, power)

    def traffic(self, factor: np.ndarray) -> None:
        """Fewer requests served: requests and network follow."""
        for key in ("rps", "net_rx", "net_tx"):
            self.row[key] = self.row[key] * factor

    # ------------------------------------------------------------------ scenarios (spec 9.1)
    def s1_memory_leak(self) -> None:
        """Memory ratio climbs steadily; GC pause rises; latency rises late. Failure = OOM restart."""
        r, p = self.row, self.p
        leak = (1.0 - p) * r["mem_ratio"] + p * OOM_RATIO  # GC stops reclaiming: the saw-tooth fades out
        latency, gc = r["latency"].copy(), r["gc"].copy()
        r["gc"] = gc * (1.0 + 4.0 * p**1.5)
        self.drive("latency", self.lat_base, 0.6 * LATENCY_PRE_MS, 0.6 * LATENCY_PRE_MS, power=4.0)
        if not self.failing:
            r["mem_ratio"] = leak
            return
        restarted = 0.25 + 0.05 * self.inc.shape  # fresh JVM after the OOM kill
        hold, recovery = self.phase == HOLD, self.phase == RECOVERY
        r["mem_ratio"] = np.where(
            hold, restarted, np.where(recovery, p * restarted + (1.0 - p) * r["mem_ratio"], leak)
        )
        restart = self.broken  # errors and latency while the instance restarts, then they settle
        r["error"] = np.where(
            restart, r["error"] + (self.inc.error_target_pct - self.err_base) * p**2, r["error"]
        )
        r["latency"] = np.where(
            restart, latency + (self.inc.latency_target_ms - self.lat_base) * p**2, r["latency"]
        )
        r["gc"] = np.where(restart, gc * 0.3, r["gc"])
        r["threads"] = np.where(hold, r["threads"] * 0.5, r["threads"])

    def s2_cpu_runaway(self) -> None:
        """CPU saturates; threads and latency rise."""
        r, c = self.row, self.p**1.5
        r["cpu"] = r["cpu"] + (98.0 - r["cpu"]) * c
        r["threads"] = r["threads"] + 0.8 * self.profile.threads_extra * c
        r["gc"] = r["gc"] * (1.0 + c)
        self.latency()

    def s3_thread_pool_exhaustion(self) -> None:
        """Threads climb to a plateau; latency and errors rise while CPU stays modest."""
        r, p = self.row, self.p
        plateau = (self.profile.threads_base + self.profile.threads_extra) * (2.5 + self.inc.shape)
        climb = 1.0 - (1.0 - p) ** 3  # fast at first, then flat
        r["threads"] = r["threads"] + (plateau - r["threads"]) * climb
        r["cpu"] = r["cpu"] + 5.0 * p
        self.latency()
        self.errors()

    def s4_disk_io_contention(self) -> None:
        """Disk throughput saturates; latency rises; request rate falls."""
        r, c = self.row, self.p**1.5
        saturation = 1.5e8 + 1.0e8 * self.inc.shape  # bytes/s the device can deliver
        r["disk_r"] = r["disk_r"] + (saturation - r["disk_r"]) * c
        r["disk_w"] = r["disk_w"] + (1.3 * saturation - r["disk_w"]) * c
        factor = 1.0 - 0.5 * c
        self.traffic(factor)
        cpu_base = self.profile.cpu_base
        r["cpu"] = cpu_base + (r["cpu"] - cpu_base) * factor + 3.0 * c  # less work, some I/O wait
        self.latency()

    def s5_network_saturation(self) -> None:
        """Throughput plateaus then falls; errors and latency rise."""
        r, p = self.row, self.p
        late = np.clip((p - 0.4) / 0.6, 0.0, 1.0)
        prof = self.profile
        for key, per_request in (("net_rx", prof.rx_per_req), ("net_tx", prof.tx_per_req)):
            # the link stops following the load (ceiling = its traffic at about mean load) ...
            ceiling = prof.base_rps * per_request * (0.9 + 0.2 * self.inc.shape)
            ceiling_now = r[key] + (np.minimum(r[key], ceiling) - r[key]) * np.clip(p / 0.4, 0.0, 1.0)
            r[key] = ceiling_now * (1.0 - 0.6 * late)  # ... then delivers less and less
        r["rps"] = r["rps"] * (1.0 - 0.3 * late)
        self.latency()
        self.errors()

    def s6_slow_downstream(self) -> None:
        """Latency and threads rise, request rate falls, CPU flat (invisible to CPU thresholds)."""
        r, c = self.row, self.p**1.5
        r["threads"] = r["threads"] + 1.5 * self.profile.threads_extra * c
        self.traffic(1.0 - 0.4 * c)
        r["cpu"] = r["cpu"] * (1.0 - 0.25 * c)  # waiting threads use no CPU
        self.latency()


SIGNATURES: dict[str, Callable[[Effect], None]] = {
    "S1": Effect.s1_memory_leak,
    "S2": Effect.s2_cpu_runaway,
    "S3": Effect.s3_thread_pool_exhaustion,
    "S4": Effect.s4_disk_io_contention,
    "S5": Effect.s5_network_saturation,
    "S6": Effect.s6_slow_downstream,
    "S7": Effect.s6_slow_downstream,  # S7 = S6 on every instance of the cascade, each with its own window
}
