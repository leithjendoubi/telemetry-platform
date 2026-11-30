"""Benign confounders B1-B3 and delivery noise B5 (spec 9.1); live delivery of late and repeated events."""

import unittest
from dataclasses import replace
from datetime import date

import numpy as np

from fleet_sim.config import ConfounderConfig, FleetConfig, ScenarioConfig
from fleet_sim.confounders import MEMORY_REFILL_MS, RESTART_BLIP_MS
from fleet_sim.live import LiveRunner
from fleet_sim.model import MAX_DELAY_STEPS, FleetModel

EPOCH = date(1970, 1, 1)
DAY = (date(2026, 1, 6) - EPOCH).days
BASE = FleetConfig(services=4, instances_per_service=5)  # no incidents: effects are compared one to one
BUSY = ConfounderConfig(
    traffic_spikes_per_day=40,
    deployments_per_day=30,
    batch_job_service_share=0.5,
)


def with_confounders(**overrides) -> FleetConfig:
    return replace(BASE, confounders=replace(BUSY, **overrides))


class ConfounderTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg = with_confounders()
        cls.model = FleetModel(cls.cfg)
        cls.quiet = FleetModel(BASE)

    def day(self, model, service, day=DAY):
        return model.service_day(service, day)

    def episodes(self, kind):
        return [
            e
            for s in range(self.cfg.services)
            for e in self.model.confounders.episodes_for(s, DAY)
            if e.kind == kind and e.start_ms >= DAY * 86_400_000 and e.end_ms < (DAY + 1) * 86_400_000
        ]

    def test_b1_spike_multiplies_traffic_but_not_latency_or_errors(self):
        spikes = self.episodes("B1")
        self.assertGreater(len(spikes), 5)
        for e in spikes:
            on, off = self.day(self.model, e.service), self.day(self.quiet, e.service)
            mid = (e.start_ms + e.end_ms) // 2
            for inst in e.instances:
                i = int(np.searchsorted(on.ts_ms[inst], mid))
                ratio = on.metrics["httpRequestsPerSec"][inst, i] / off.metrics["httpRequestsPerSec"][inst, i]
                self.assertAlmostEqual(ratio, e.intensity, delta=0.05 * e.intensity)
                self.assertGreaterEqual(
                    on.metrics["cpuUsagePercent"][inst, i], off.metrics["cpuUsagePercent"][inst, i]
                )
            blips = np.zeros(on.ts_ms.shape, dtype=bool)  # restarts (B2) do move latency and errors
            for b2 in self.model.confounders.episodes_for(e.service, DAY):
                if b2.kind == "B2":
                    for inst in b2.instances:
                        at = b2.restart_ms(inst)
                        blips[inst] |= (on.ts_ms[inst] >= at) & (on.ts_ms[inst] < at + RESTART_BLIP_MS)
            for key in ("httpLatencyP95Ms", "httpErrorRatePercent"):
                np.testing.assert_array_equal(on.metrics[key][~blips], off.metrics[key][~blips], err_msg=key)
        self.assertTrue(all(2.0 <= e.intensity <= 5.0 for e in spikes))  # spec 9.1: 2x to 5x

    def test_b2_rolling_restart_resets_memory_with_a_brief_blip(self):
        deployments = self.episodes("B2")
        self.assertGreater(len(deployments), 5)
        restarts_of = {}  # (service, instance) -> every restart time, to skip overlapping deployments
        for s in range(self.cfg.services):
            for d in self.model.confounders.episodes_for(s, DAY):
                if d.kind == "B2":
                    for i in d.instances:
                        restarts_of.setdefault((s, i), []).append(d.restart_ms(i))
        checked = 0
        for e in deployments:
            sd = self.day(self.model, e.service)
            restarts = sorted(e.restart_ms(i) for i in e.instances)
            self.assertEqual(len(set(restarts)), len(e.instances), "one instance after the other")
            for inst in e.instances:
                at = e.restart_ms(inst)
                others = [r for r in restarts_of[(e.service, inst)] if r != at]
                if any(abs(r - at) < MEMORY_REFILL_MS + 120_000 for r in others):
                    continue
                checked += 1
                t = sd.ts_ms[inst]
                ratio = sd.metrics["memoryUsedBytes"][inst] / sd.metrics["memoryLimitBytes"][inst]
                first = int(np.searchsorted(t, at))
                if first >= len(t):
                    continue
                self.assertLess(ratio[first], 0.3)
                blip = (t >= at) & (t < at + RESTART_BLIP_MS)
                self.assertLessEqual(int(blip.sum()), 2, "at most 2 samples: never a 60-s breach")
                self.assertTrue((sd.metrics["httpErrorRatePercent"][inst][blip] < 5.0).all())
                settled = (t >= at + MEMORY_REFILL_MS) & (t < at + MEMORY_REFILL_MS + 60_000)
                if settled.any():
                    self.assertGreater(ratio[settled].min(), 0.3)
        self.assertGreater(checked, 20)

    def test_b3_nightly_jobs_repeat_on_the_same_instances_at_about_the_same_time(self):
        model = FleetModel(self.cfg)
        nights = [
            [e for e in model.confounders.episodes(d) if e.kind == "B3"] for d in (DAY, DAY + 1, DAY + 2)
        ]
        self.assertTrue(nights[0])
        self.assertEqual(round(0.5 * self.cfg.services), len(nights[0]))
        for a, b in zip(nights[0], nights[1], strict=True):
            self.assertEqual((a.service, a.instances), (b.service, b.instances))
            self.assertLessEqual(abs((b.start_ms - 86_400_000) - a.start_ms), 20 * 60_000)
        for e in nights[0]:
            on, off = self.day(self.model, e.service), self.day(self.quiet, e.service)
            mid = (e.start_ms + e.end_ms) // 2
            for inst in e.instances:
                i = int(np.searchsorted(on.ts_ms[inst], mid))
                ratio = (
                    on.metrics["diskWriteBytesPerSec"][inst, i] / off.metrics["diskWriteBytesPerSec"][inst, i]
                )
                self.assertGreaterEqual(ratio, 4.0)
                self.assertGreater(
                    on.metrics["cpuUsagePercent"][inst, i], off.metrics["cpuUsagePercent"][inst, i]
                )

    def test_confounders_are_labelled_normal(self):
        for s in range(self.cfg.services):
            sd = self.day(self.model, s)
            tagged = np.isin(sd.labels.scenario, ["B1", "B2", "B3"])
            self.assertTrue(tagged.any())
            self.assertEqual(int(sd.labels.label[tagged].sum()), 0)
            self.assertFalse(sd.labels.excluded[tagged].any())

    def test_incident_tags_win_over_confounder_tags(self):
        cfg = replace(
            with_confounders(traffic_spikes_per_day=400), scenarios=ScenarioConfig(incidents_per_day=200)
        )
        model = FleetModel(cfg)
        found = False
        for s in range(cfg.services):
            sd = model.service_day(s, DAY)
            in_incident = sd.labels.incident_id != ""
            self.assertTrue(np.char.startswith(sd.labels.scenario[in_incident].astype(str), "S").all())
            found |= bool(in_incident.any())
        self.assertTrue(found)


class DeliveryNoiseTests(unittest.TestCase):
    """B5: jitter, late and repeated deliveries (dropped samples: test_model.py)."""

    def setUp(self):
        self.cfg = replace(BASE, jitter_ms=500, late_rate=0.02, duplicate_rate=0.03)
        self.sd = FleetModel(self.cfg).service_day(1, DAY)

    def test_jitter_moves_samples_but_keeps_them_in_their_interval(self):
        plain = FleetModel(BASE).service_day(1, DAY)
        moved = self.sd.ts_ms - plain.ts_ms
        self.assertTrue((np.abs(moved) <= 500).all())
        self.assertGreater(np.count_nonzero(moved), moved.size // 2)
        interval = (self.sd.ts_ms - DAY * 86_400_000) // 15_000
        np.testing.assert_array_equal(interval, np.arange(5_760)[None, :].repeat(5, axis=0))

    def test_late_and_duplicate_shares_and_they_never_overlap(self):
        late = self.sd.delay_ms > 0
        self.assertAlmostEqual(late.mean(), 0.02, delta=0.004)
        self.assertAlmostEqual(self.sd.duplicate.mean(), 0.03, delta=0.004)
        self.assertFalse((late & self.sd.duplicate).any())
        steps = self.sd.delay_ms[late] // 15_000
        self.assertEqual(int(steps.min()), 1)
        self.assertEqual(int(steps.max()), MAX_DELAY_STEPS)
        self.assertTrue((self.sd.delay_ms[late] % 15_000 == 0).all())

    def test_noise_off_by_default(self):
        sd = FleetModel(BASE).service_day(1, DAY)
        self.assertFalse(sd.delay_ms.any())
        self.assertFalse(sd.duplicate.any())


class LiveDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.cfg = replace(BASE, late_rate=0.02, duplicate_rate=0.03)
        self.runner = LiveRunner(FleetModel(self.cfg), url="http://unused.invalid", speed=1.0)
        self.sd = self.runner.model.service_day(0, DAY)

    def batch_ids(self, step):
        batch = self.runner.build_batch(0, DAY * 86_400 + step * 15)
        return [] if batch is None else [e["eventId"] for e in batch["events"]]

    def event_id(self, inst, step):
        return self.sd.event_at(inst, step)["eventId"]

    def test_a_late_event_arrives_k_intervals_later_only(self):
        inst, step = (int(x[0]) for x in np.nonzero(self.sd.delay_ms[:, 100:] > 0))
        step += 100
        k = int(self.sd.delay_ms[inst, step]) // 15_000
        eid = self.event_id(inst, step)
        self.assertNotIn(eid, self.batch_ids(step))
        self.assertIn(eid, self.batch_ids(step + k))
        sent = sum(eid in self.batch_ids(s) for s in range(step, step + MAX_DELAY_STEPS + 1))
        self.assertEqual(sent, 1)

    def test_a_duplicated_event_is_sent_in_two_consecutive_batches(self):
        inst, step = (int(x[0]) for x in np.nonzero(self.sd.duplicate[:, 100:] & self.sd.keep[:, 100:]))
        step += 100
        eid = self.event_id(inst, step)
        self.assertIn(eid, self.batch_ids(step))
        self.assertIn(eid, self.batch_ids(step + 1))
        self.assertNotIn(eid, self.batch_ids(step + 2))

    def test_events_from_before_the_run_are_not_sent_late(self):
        inst, step = (int(x[0]) for x in np.nonzero(self.sd.delay_ms[:, 100:] > 0))
        step += 100
        k = int(self.sd.delay_ms[inst, step]) // 15_000
        self.runner._first_step = DAY * 5_760 + step + 1  # the run starts after the sample was taken
        self.assertNotIn(self.event_id(inst, step), self.batch_ids(step + k))


if __name__ == "__main__":
    unittest.main()
