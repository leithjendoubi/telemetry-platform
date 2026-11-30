"""Metric signatures of S1-S7 and the breach timing the ground truth promises (spec 9.1)."""

import unittest
from dataclasses import replace
from datetime import date

import helpers
import numpy as np

from fleet_sim.config import FleetConfig
from fleet_sim.model import FleetModel
from fleet_sim.schedule import DAY_MS

EPOCH = date(1970, 1, 1)
FIRST = (date(2026, 1, 5) - EPOCH).days
DAYS = 3  # incidents of the middle day are checked; neighbours give the context across midnight
D1 = FleetConfig.from_yaml(helpers.DEFAULT_CONFIG)
# a small fleet with many incidents, so every scenario and self-healing case occurs several times
CFG = replace(D1, services=8, scenarios=replace(D1.scenarios, incidents_per_day=120))
SUSTAINED = 4  # 60 s at 15 s sampling


class Series:
    """One instance's metrics over all generated days, as flat arrays in time order."""

    def __init__(self, model: FleetModel, service: int, instance: int):
        days = [model.service_day(service, d) for d in range(FIRST, FIRST + DAYS)]
        self.ts = np.concatenate([sd.ts_ms[instance] for sd in days])
        self.m = {
            key: np.concatenate([sd.metrics[key][instance].astype(float) for sd in days])
            for key in days[0].metrics
        }
        self.mem_ratio = self.m["memoryUsedBytes"] / self.m["memoryLimitBytes"]
        breach = (self.m["httpLatencyP95Ms"] > 1000.0) | (self.m["httpErrorRatePercent"] > 5.0)
        run = np.convolve(breach.astype(int), np.ones(SUSTAINED, dtype=int), mode="full")[: len(breach)]
        self.sustained_end = run >= SUSTAINED  # True at the 4th breaching sample in a row

    def first_breach(self, start_ms: int, end_ms: int) -> int | None:
        """Time of the first sample of a 60 s breach that starts inside [start, end)."""
        idx = np.flatnonzero(self.sustained_end & (self.ts >= start_ms) & (self.ts < end_ms + 60_000))
        idx = [i - SUSTAINED + 1 for i in idx if self.ts[i - SUSTAINED + 1] >= start_ms]
        idx = [i for i in idx if self.ts[i] < end_ms]
        return int(self.ts[idx[0]]) if idx else None

    def mean(self, key: str, start_ms: int, end_ms: int) -> float:
        sel = (self.ts >= start_ms) & (self.ts < end_ms)
        values = self.mem_ratio if key == "mem_ratio" else self.m[key]
        return float(values[sel].mean())


class FaultTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = FleetModel(CFG)
        cls.incidents = cls.model.schedule.incidents(FIRST + 1)
        cls.series: dict[tuple[int, int], Series] = {}

    def series_of(self, service: int, instance: int) -> Series:
        key = (service, instance)
        if key not in self.series:
            self.series[key] = Series(self.model, service, instance)
        return self.series[key]

    def windows(self, *scenarios, healing=None):
        for inc in self.incidents:
            if inc.scenario in scenarios and (healing is None or inc.self_healing == healing):
                for w in inc.windows:
                    yield inc, w

    def test_the_fleet_has_every_case(self):
        kinds = {(inc.scenario, inc.self_healing) for inc in self.incidents}
        for s in ("S1", "S2", "S3", "S4", "S5", "S6", "S7"):
            self.assertIn((s, False), kinds)
        self.assertTrue(any(h for _, h in kinds))

    def test_slo_breach_begins_at_the_recorded_failure(self):
        checked = 0
        for inc, w in self.windows("S2", "S3", "S4", "S5", "S6", "S7", healing=False):
            s = self.series_of(w.service, w.instance)
            first = s.first_breach(w.onset_ms, w.recovery_ms)
            self.assertIsNotNone(first, inc.incident_id)
            # the first 60-s breach starts at the failure (one sample of tolerance either side)
            self.assertLessEqual(abs(first - w.failure_ms), 15_000, inc.incident_id)
            checked += 1
        self.assertGreater(checked, 20)

    def test_memory_leak_reaches_the_oom_ratio_at_failure_then_restarts(self):
        for inc, w in self.windows("S1", healing=False):
            s = self.series_of(w.service, w.instance)
            ramp = (s.ts >= w.onset_ms) & (s.ts < w.failure_ms)
            over = np.flatnonzero(
                (s.mem_ratio >= 0.97) & (s.ts >= w.onset_ms) & (s.ts <= w.failure_ms + 15_000)
            )
            self.assertTrue(len(over), inc.incident_id)
            early = w.failure_ms - s.ts[over[0]]
            self.assertLessEqual(early, 0.03 * inc.ramp_s * 1000 + 15_000, inc.incident_id)
            self.assertIsNone(
                s.first_breach(w.onset_ms, w.failure_ms - 15_000), "no SLO breach before the OOM"
            )
            self.assertLess(s.mean("mem_ratio", w.peak_ms + 15_000, w.hold_end_ms), 0.4, "restarted")
            self.assertTrue(ramp.any())

    def test_self_healing_incidents_never_breach(self):
        checked = 0
        for inc, w in self.windows("S1", "S2", "S3", "S4", "S5", "S6", "S7", healing=True):
            s = self.series_of(w.service, w.instance)
            self.assertIsNone(s.first_breach(w.onset_ms, w.recovery_ms), inc.incident_id)
            inside = (s.ts >= w.onset_ms) & (s.ts < w.recovery_ms)
            self.assertLess(s.mem_ratio[inside].max(), 0.97, inc.incident_id)
            checked += 1
        self.assertGreater(checked, 5)

    def test_normal_traffic_never_breaches(self):
        busy: dict[tuple[int, int], list[tuple[int, int]]] = {}
        for d in range(FIRST - 1, FIRST + DAYS):
            for inc in self.model.schedule.incidents(d):
                for w in inc.windows:
                    busy.setdefault((w.service, w.instance), []).append((w.onset_ms, w.blocked_until_ms))
        start, end = FIRST * DAY_MS, (FIRST + DAYS) * DAY_MS
        for service in range(CFG.services):
            for instance in range(CFG.instances_per_service):
                s = self.series_of(service, instance)
                calm = np.ones(len(s.ts), dtype=bool)
                for a, b in busy.get((service, instance), []):
                    calm &= ~((s.ts >= a) & (s.ts <= b))
                self.assertFalse((s.sustained_end & calm).any(), (service, instance))
                self.assertLess(s.mem_ratio[calm].max(), 0.96)
                self.assertTrue(s.ts[0] >= start and s.ts[-1] < end)

    # ------------------------------------------------------------------ signatures of spec 9.1
    def compare(self, scenario, key):
        """Mean of `key` in the last 30 % of the ramp divided by the 20 minutes before onset, per window."""
        ratios = []
        for inc, w in self.windows(scenario, healing=False):
            s = self.series_of(w.service, w.instance)
            before = s.mean(key, w.onset_ms - 20 * 60_000, w.onset_ms)
            late = s.mean(key, w.peak_ms - int(0.3 * inc.ramp_s * 1000), w.peak_ms)
            ratios.append(late / before)
        self.assertTrue(ratios, scenario)
        return float(np.median(ratios))

    def test_s1_memory_and_gc_rise(self):
        self.assertGreater(self.compare("S1", "mem_ratio"), 1.4)
        self.assertGreater(self.compare("S1", "gcPauseMsPerMin"), 2.5)

    def test_s2_cpu_saturates_with_threads_and_latency(self):
        for _inc, w in self.windows("S2", healing=False):
            s = self.series_of(w.service, w.instance)
            self.assertGreater(s.mean("cpuUsagePercent", w.peak_ms - 60_000, w.peak_ms), 90.0)
        self.assertGreater(self.compare("S2", "activeThreadCount"), 1.2)
        self.assertGreater(self.compare("S2", "httpLatencyP95Ms"), 2.0)

    def test_s3_threads_plateau_while_cpu_stays_modest(self):
        self.assertGreater(self.compare("S3", "activeThreadCount"), 2.0)
        self.assertLess(self.compare("S3", "cpuUsagePercent"), 1.4)
        self.assertGreater(self.compare("S3", "httpErrorRatePercent"), 2.0)

    def test_s4_disk_saturates_and_requests_fall(self):
        self.assertGreater(self.compare("S4", "diskWriteBytesPerSec"), 10.0)
        self.assertLess(self.compare("S4", "httpRequestsPerSec"), 0.8)
        self.assertGreater(self.compare("S4", "httpLatencyP95Ms"), 2.0)

    def test_s5_throughput_falls_errors_rise(self):
        self.assertLess(self.compare("S5", "networkTxBytesPerSec"), 0.8)
        self.assertGreater(self.compare("S5", "httpErrorRatePercent"), 2.0)

    def test_s6_latency_and_threads_rise_cpu_does_not(self):
        self.assertGreater(self.compare("S6", "httpLatencyP95Ms"), 2.0)
        self.assertGreater(self.compare("S6", "activeThreadCount"), 1.2)
        self.assertLess(self.compare("S6", "httpRequestsPerSec"), 0.85)
        self.assertLess(self.compare("S6", "cpuUsagePercent"), 1.0)

    def test_s7_spreads_to_dependent_services(self):
        for inc in self.incidents:
            if inc.scenario != "S7" or inc.self_healing:
                continue
            failing_services = {
                w.service
                for w in inc.windows
                if self.series_of(w.service, w.instance).first_breach(w.onset_ms, w.recovery_ms) is not None
            }
            self.assertGreaterEqual(len(failing_services), 2, inc.incident_id)  # spec 9.1: >= 2 services


class PurityTests(unittest.TestCase):
    def test_a_service_day_is_the_same_alone_or_after_its_neighbours(self):
        alone = FleetModel(CFG).service_day(3, FIRST + 1)
        walked = FleetModel(CFG)
        walked.service_day(3, FIRST)
        after = walked.service_day(3, FIRST + 1)
        for key in alone.metrics:
            np.testing.assert_array_equal(alone.metrics[key], after.metrics[key], err_msg=key)

    def test_without_incidents_the_metrics_are_those_of_v0(self):
        quiet = replace(CFG, scenarios=replace(CFG.scenarios, incidents_per_day=0))
        a = FleetModel(quiet).service_day(2, FIRST)
        b = FleetModel(CFG).service_day(2, FIRST)
        touched = np.zeros(a.ts_ms.shape, dtype=bool)
        for _inc, w in FleetModel(CFG).schedule.windows_for(2, FIRST):
            touched[w.instance] |= (a.ts_ms[w.instance] >= w.onset_ms) & (a.ts_ms[w.instance] < w.recovery_ms)
        self.assertTrue(touched.any())
        for key in a.metrics:
            np.testing.assert_array_equal(a.metrics[key][~touched], b.metrics[key][~touched], err_msg=key)


if __name__ == "__main__":
    unittest.main()
