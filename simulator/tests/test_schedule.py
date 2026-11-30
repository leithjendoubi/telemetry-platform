"""Incident schedule and labels (spec 9.1-9.2, FR-SIM-02, FR-SIM-04)."""

import json
import tempfile
import unittest
from collections import Counter
from dataclasses import replace
from datetime import date
from itertools import pairwise
from pathlib import Path

import helpers
import numpy as np

from fleet_sim.config import FleetConfig, ScenarioConfig
from fleet_sim.groundtruth import SCENARIOS, rule_errors
from fleet_sim.model import FleetModel
from fleet_sim.offline import generate_dataset
from fleet_sim.schedule import BUFFER_MS, DAY_MS, GRACE_MS, Incident, Schedule, Window

EPOCH = date(1970, 1, 1)
D1_START = (date(2026, 1, 1) - EPOCH).days
D1 = FleetConfig.from_yaml(helpers.DEFAULT_CONFIG)
D1_DAYS = range(D1_START, D1_START + 10)


def positives(incidents) -> int:
    """Positive samples implied by the windows (15 s grid, spec 9.2 inclusive bounds)."""
    return sum(
        max(0, (w.recovery_ms - w.onset_ms - GRACE_MS) // 15_000 + 1)
        for inc in incidents
        for w in inc.windows
    )


class ScheduleD1Tests(unittest.TestCase):
    """Properties of the D1 configuration over its 10 days (cheap: no metrics are generated)."""

    @classmethod
    def setUpClass(cls):
        cls.schedule = Schedule(D1)
        cls.incidents = [inc for d in D1_DAYS for inc in cls.schedule.incidents(d)]

    def test_every_record_satisfies_the_contract(self):
        validator = helpers.make_validator(helpers.INCIDENT_SCHEMA_PATH)
        for inc in self.incidents:
            record = inc.to_record(D1)
            self.assertEqual([e.message for e in validator.iter_errors(record)], [], inc.incident_id)
            self.assertEqual(rule_errors(record), [], inc.incident_id)

    def test_positive_share_is_in_the_spec_range(self):
        prevalence = positives(self.incidents) / (D1.events_per_day * len(D1_DAYS))
        self.assertGreaterEqual(prevalence, 0.010)  # spec 9.1: range 1.0-2.0 %, about 1.5 %
        self.assertLessEqual(prevalence, 0.020)
        self.assertAlmostEqual(prevalence, 0.015, delta=0.002)

    def test_every_scenario_occurs_and_about_15_percent_self_heal(self):
        counts = Counter(inc.scenario for inc in self.incidents)
        self.assertEqual(sorted(counts), list(SCENARIOS))
        self.assertGreaterEqual(min(counts.values()), 20)
        healing = sum(inc.self_healing for inc in self.incidents) / len(self.incidents)
        self.assertAlmostEqual(healing, 0.15, delta=0.03)

    def test_ramps_lie_in_the_scenario_ranges(self):
        for inc in self.incidents:
            spec = SCENARIOS[inc.scenario]
            self.assertGreaterEqual(inc.ramp_s, spec.ramp_min_s, inc.incident_id)
            self.assertLessEqual(inc.ramp_s, spec.ramp_max_s, inc.incident_id)
            for w in inc.windows:
                self.assertEqual(w.peak_ms - w.onset_ms, inc.ramp_s * 1000)

    def test_one_instance_never_has_overlapping_incidents_even_across_midnight(self):
        by_instance: dict[tuple[int, int], list[tuple[int, int]]] = {}
        for inc in self.incidents:
            for w in inc.windows:
                by_instance.setdefault((w.service, w.instance), []).append((w.onset_ms, w.blocked_until_ms))
        for key, spans in by_instance.items():
            spans.sort()
            for (_, end), (start, _) in pairwise(spans):
                self.assertGreater(start, end, key)
        crossing = [
            inc
            for inc in self.incidents
            if any(w.onset_ms // DAY_MS != w.recovery_ms // DAY_MS for w in inc.windows)
        ]
        self.assertTrue(crossing, "D1 should contain incidents that cross midnight")

    def test_cascades_spread_with_a_lag_to_other_services(self):
        cascades = [inc for inc in self.incidents if inc.scenario == "S7"]
        self.assertTrue(cascades)
        for inc in cascades:
            root = [w for w in inc.windows if w.service == inc.root_service]
            others = [w for w in inc.windows if w.service != inc.root_service]
            self.assertEqual(len(root), D1.instances_per_service)
            self.assertTrue(others)
            self.assertGreater(min(w.onset_ms for w in others), min(w.onset_ms for w in root))


class DeterminismTests(unittest.TestCase):
    def test_a_day_does_not_depend_on_which_days_were_drawn_before(self):
        alone = Schedule(D1).incidents(D1_START + 5)
        walked = Schedule(D1)
        for d in range(D1_START - 3, D1_START + 6):
            walked.incidents(d)
        self.assertEqual(alone, walked.incidents(D1_START + 5))
        self.assertTrue(alone)

    def test_same_seed_same_incidents_other_seed_others(self):
        self.assertEqual(Schedule(D1).incidents(D1_START), Schedule(D1).incidents(D1_START))
        self.assertNotEqual(
            Schedule(D1).incidents(D1_START), Schedule(replace(D1, seed=7)).incidents(D1_START)
        )

    def test_switched_off_means_no_incidents(self):
        self.assertEqual(Schedule(FleetConfig()).incidents(D1_START), [])
        small = FleetConfig(services=1, scenarios=ScenarioConfig(incidents_per_day=50, weights={"S7": 1}))
        self.assertEqual(Schedule(small).incidents(D1_START), [], "a cascade needs 2 services")


class LabelTests(unittest.TestCase):
    """Spec 9.2 on a hand-made window: y = 1 in [onset + 2 min, recovery]; grace and buffer excluded."""

    def setUp(self):
        day = D1_START
        self.onset = day * DAY_MS + 10 * 3_600_000  # 10:00
        w = Window(
            service=0,
            instance=1,
            onset_ms=self.onset,
            peak_ms=self.onset + 600_000,
            hold_end_ms=self.onset + 900_000,
            recovery_ms=self.onset + 1_200_000,
            level=1.0,
        )
        inc = Incident("S2-20260101-0000", "S2", 0, False, 600, 1400.0, 8.0, 0.5, (w,))
        self.schedule = Schedule(FleetConfig(services=1, instances_per_service=2))
        self.schedule._incidents = {day - 1: [], day: [inc]}
        self.w = w
        steps = np.arange(5_760, dtype=np.int64) * 15_000 + day * DAY_MS
        self.ts = np.vstack([steps, steps])
        self.labels = self.schedule.labels(0, day, self.ts)

    def at(self, ts_ms):
        i = int(np.searchsorted(self.ts[1], ts_ms))
        self.assertEqual(self.ts[1, i], ts_ms)
        lb = self.labels
        return int(lb.label[1, i]), bool(lb.excluded[1, i]), lb.scenario[1, i], lb.incident_id[1, i]

    def test_boundaries(self):
        w = self.w
        self.assertEqual(self.at(w.onset_ms - 15_000), (0, False, "", ""))
        self.assertEqual(self.at(w.onset_ms), (0, True, "S2", "S2-20260101-0000"))  # grace zone
        self.assertEqual(self.at(w.onset_ms + GRACE_MS - 15_000), (0, True, "S2", "S2-20260101-0000"))
        self.assertEqual(self.at(w.onset_ms + GRACE_MS), (1, False, "S2", "S2-20260101-0000"))
        self.assertEqual(self.at(w.recovery_ms), (1, False, "S2", "S2-20260101-0000"))  # inclusive
        self.assertEqual(self.at(w.recovery_ms + 15_000), (0, True, "S2", "S2-20260101-0000"))  # buffer
        self.assertEqual(self.at(w.recovery_ms + BUFFER_MS), (0, True, "S2", "S2-20260101-0000"))
        self.assertEqual(self.at(w.recovery_ms + BUFFER_MS + 15_000), (0, False, "", ""))

    def test_other_instances_stay_normal(self):
        self.assertEqual(int(self.labels.label[0].sum()), 0)
        self.assertFalse(self.labels.excluded[0].any())
        self.assertEqual(int(self.labels.label[1].sum()), (1_200_000 - GRACE_MS) // 15_000 + 1)


class DatasetGroundTruthTests(unittest.TestCase):
    """The rows and incidents.jsonl of a generated dataset agree with each other."""

    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls._tmp.name)
        cfg = replace(
            D1, services=3, instances_per_service=4, scenarios=replace(D1.scenarios, incidents_per_day=60)
        )
        cls.manifest = generate_dataset(cfg, cls.root, start=date(2026, 1, 1), days=2, fmt="csv")
        import pandas as pd

        cls.rows = pd.concat(
            pd.read_csv(cls.root / f["path"], keep_default_na=False) for f in cls.manifest["files"]
        )
        lines = (cls.root / "incidents.jsonl").read_text(encoding="utf-8").splitlines()
        cls.records = [json.loads(x) for x in lines]

    @classmethod
    def tearDownClass(cls):
        cls._tmp.cleanup()

    def test_manifest_counts_match_the_files(self):
        m = self.manifest
        self.assertEqual(m["totals"]["incidents"], len(self.records))
        self.assertEqual(m["incidentsFile"]["lines"], len(self.records))
        self.assertEqual(m["totals"]["labelPositive"], int(self.rows["label"].sum()))
        self.assertEqual(m["totals"]["labelExcluded"], int(self.rows["label_excluded"].sum()))
        self.assertGreater(m["totals"]["labelPositive"], 0)

    def test_every_labelled_row_belongs_to_a_listed_incident_window(self):
        windows = {
            (r["incidentId"], x["instanceId"]): (
                helpers.parse_ts(x["onset"]),
                helpers.parse_ts(x["recovery"]),
            )
            for r in self.records
            for x in r["instances"]
        }
        tagged = self.rows[self.rows["incident_id"] != ""]
        self.assertTrue(len(tagged))
        for row in tagged.itertuples():
            onset, recovery = windows[(row.incident_id, row.instance_id)]
            t = helpers.parse_ts(row.event_time)
            if row.label == 1:
                self.assertTrue(onset.timestamp() + 120 <= t.timestamp() <= recovery.timestamp(), row)
            else:
                self.assertTrue(row.label_excluded, row)
        self.assertFalse(((self.rows["label"] == 1) & (self.rows["incident_id"] == "")).any())

    def test_records_are_sorted_and_valid(self):
        keys = [(r["onset"], r["incidentId"]) for r in self.records]
        self.assertEqual(keys, sorted(keys))
        for r in self.records:
            self.assertEqual(rule_errors(r), [])


class ModelLabelsTests(unittest.TestCase):
    def test_service_day_labels_follow_the_schedule(self):
        model = FleetModel(replace(D1, services=4))
        day = D1_START + 2
        found = False
        for s in range(4):
            sd = model.service_day(s, day)
            expected = model.schedule.labels(s, day, sd.ts_ms)
            np.testing.assert_array_equal(sd.labels.label, expected.label)
            found |= bool(sd.labels.label.any())
        self.assertTrue(found)


if __name__ == "__main__":
    unittest.main()
