"""live --inject (AT-05): a chosen fault on a chosen instance, in the ground truth and in the metrics."""

import unittest
from dataclasses import replace
from datetime import date

import helpers
import numpy as np
from jsonschema import Draft202012Validator, FormatChecker
from test_live import FakeGateway, make_runner

from fleet_sim.config import SERVICE_NAMES, FleetConfig
from fleet_sim.live import Injection
from fleet_sim.model import FleetModel
from fleet_sim.offline import incidents_between
from fleet_sim.schedule import DAY_MS

DAY = (date(2026, 1, 6) - date(1970, 1, 1)).days
D1 = FleetConfig.from_yaml(helpers.DEFAULT_CONFIG)
CFG = replace(D1, services=4)


class ParseTests(unittest.TestCase):
    def test_parses_minute_and_ramp(self):
        self.assertEqual(
            Injection.parse("S6:checkout-api-07@15/12"), Injection("S6", "checkout-api-07", 15.0, 12.0)
        )
        # default ramp: middle of the scenario's range (S6: 5..30 min)
        self.assertEqual(Injection.parse("S6:cart-api-01@20").ramp_minutes, 17.5)

    def test_rejects_what_cannot_be_injected(self):
        for text in (
            "S7:checkout-api-01@5",
            "S6:checkout-api@5",
            "S6:checkout-api-01",
            "X1:checkout-api-01@5",
        ):
            with self.assertRaises(ValueError, msg=text):
                Injection.parse(text)


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        self.model = FleetModel(CFG)

    def test_replaces_overlapping_drawn_incidents_and_is_in_the_ground_truth(self):
        drawn = next(i for i in self.model.schedule.incidents(DAY) if i.scenario != "S7")
        w = drawn.windows[0]
        instance = f"{SERVICE_NAMES[w.service]}-{w.instance + 1:02d}"
        incident = self.model.inject("S6", instance, w.onset_ms, ramp_s=600)
        ids = [i.incident_id for i in self.model.schedule.incidents(DAY)]
        self.assertNotIn(drawn.incident_id, ids)
        self.assertIn(incident.incident_id, ids)
        self.assertTrue(incident.incident_id.endswith("-9001"))
        self.assertEqual(incident.windows[0].failure_ms, w.onset_ms + 600_000)

        records = incidents_between(self.model, w.onset_ms, w.onset_ms + 3_600_000)
        record = next(r for r in records if r["incidentId"] == incident.incident_id)
        validator = Draft202012Validator(
            helpers.load_json(helpers.INCIDENT_SCHEMA_PATH), format_checker=FormatChecker()
        )
        self.assertEqual([e.message for e in validator.iter_errors(record)], [])
        self.assertFalse(record["selfHealing"])
        self.assertEqual(record["instances"][0]["instanceId"], instance)

    def test_the_metrics_breach_the_slo_at_the_failure(self):
        onset = DAY * DAY_MS + 10 * 3_600_000  # 10:00 UTC
        incident = self.model.inject("S6", "cart-api-03", onset, ramp_s=720)
        failure = incident.windows[0].failure_ms
        sd = self.model.service_day(1, DAY)  # cart-api is service 1
        ts, m = sd.ts_ms[2], sd.metrics
        breach = (m["httpLatencyP95Ms"][2].astype(float) > 1000) | (
            m["httpErrorRatePercent"][2].astype(float) > 5
        )
        before = breach[(ts >= onset) & (ts < failure - 15_000)]
        after = breach[(ts >= failure + 15_000) & (ts < failure + 120_000)]
        self.assertFalse(before.any(), "no breach during the ramp")
        self.assertTrue(after.all(), "breach from the failure on")
        # an instance next to it is unaffected
        self.assertFalse(np.any(m["httpLatencyP95Ms"][3][(ts >= failure) & (ts < failure + 120_000)] > 1000))

    def test_invalid_injections_are_refused(self):
        with self.assertRaises(ValueError):
            self.model.inject("S6", "nope-01", DAY * DAY_MS, ramp_s=600)
        with self.assertRaises(ValueError):
            self.model.inject("S6", "cart-api-03", DAY * DAY_MS, ramp_s=60)  # S6 ramps 5..30 min
        with self.assertRaises(ValueError):
            self.model.inject("S6", "cart-api-99", DAY * DAY_MS, ramp_s=600)


class LiveTests(unittest.TestCase):
    def test_live_run_injects_relative_to_its_virtual_start(self):
        with FakeGateway() as gw:
            runner = make_runner(
                gw.url, speed=600.0, duration=1.0, inject=[Injection.parse("S6:checkout-api-02@2/5")]
            )
            runner.run()
        start_ms, _ = runner.window_ms
        (incident,) = runner.injected
        self.assertEqual(incident.windows[0].onset_ms, start_ms + 120_000)
        self.assertEqual(incident.windows[0].failure_ms, start_ms + 420_000)
        self.assertIn(
            incident.incident_id,
            [r["incidentId"] for r in incidents_between(runner.model, *runner.window_ms)],
        )
