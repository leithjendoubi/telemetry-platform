import unittest

import helpers

from fleet_sim.config import (
    SCENARIO_IDS,
    SERVICE_NAMES,
    ConfigError,
    ConfounderConfig,
    FleetConfig,
    ScenarioConfig,
)


class ConfigTests(unittest.TestCase):
    def test_service_list_has_35_valid_unique_identifiers(self):
        import re

        self.assertEqual(len(SERVICE_NAMES), 35)
        self.assertEqual(len(set(SERVICE_NAMES)), 35)
        pattern = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
        for name in SERVICE_NAMES:
            self.assertRegex(name, pattern)

    def test_default_yaml_matches_spec_fleet_model(self):
        cfg = FleetConfig.from_yaml(helpers.DEFAULT_CONFIG)
        self.assertEqual(cfg.services, 35)
        self.assertEqual(cfg.instances, 350)
        self.assertEqual(cfg.steps_per_day, 5_760)
        self.assertEqual(cfg.events_per_day, 2_016_000)  # spec 4.1
        self.assertAlmostEqual(cfg.events_per_second, 23.33, places=2)
        # B5 of spec 9.1: 2 % dropped, 0.5 % late or duplicated
        self.assertEqual(cfg.drop_rate, 0.02)
        self.assertAlmostEqual(cfg.late_rate + cfg.duplicate_rate, 0.005)
        self.assertGreater(cfg.jitter_ms, 0)

    def test_default_yaml_enables_every_scenario_and_confounder(self):
        cfg = FleetConfig.from_yaml(helpers.DEFAULT_CONFIG)
        self.assertGreater(cfg.scenarios.incidents_per_day, 0)
        self.assertEqual(sorted(k for k, w in cfg.scenarios.weights.items() if w > 0), list(SCENARIO_IDS))
        self.assertEqual(cfg.scenarios.self_healing_share, 0.15)  # spec 9.1
        self.assertGreater(cfg.confounders.traffic_spikes_per_day, 0)
        self.assertGreater(cfg.confounders.deployments_per_day, 0)
        self.assertGreater(cfg.confounders.batch_job_service_share, 0)
        self.assertEqual(cfg.confounders.traffic_spike_factor, (2, 5))  # spec 9.1: 2x to 5x

    def test_code_defaults_are_the_plain_v0_fleet(self):
        cfg = FleetConfig()
        self.assertEqual(cfg.scenarios.incidents_per_day, 0)
        self.assertEqual((cfg.drop_rate, cfg.late_rate, cfg.duplicate_rate, cfg.jitter_ms), (0, 0, 0, 0))
        self.assertEqual(cfg.confounders, ConfounderConfig())
        self.assertEqual(cfg.confounders.traffic_spikes_per_day, 0)

    def test_agent_and_api_key_naming(self):
        cfg = FleetConfig()
        self.assertEqual(cfg.agent_id(0), "agent-checkout-api")
        self.assertEqual(cfg.api_key(0), "dev-agent-checkout-api")

    def test_scenario_sections_are_read_and_checked(self):
        cfg = FleetConfig.from_dict(
            {"scenarios": {"incidents_per_day": 10, "weights": {"S2": 1}, "hold_minutes": [4, 5]}}
        )
        self.assertEqual(cfg.scenarios.weights, {"S2": 1.0})
        self.assertEqual(cfg.scenarios.hold_minutes, (4, 5))
        for bad in (
            {"scenarios": [{"id": "S1"}]},  # the v0 placeholder shape
            {"scenarios": {"weights": {"S8": 1}}},
            {"scenarios": {"weights": {"S1": -1}}},
            {"scenarios": {"incidents_per_day": 5, "weights": {"S1": 0}}},
            {"scenarios": {"hold_minutes": [5, 4]}},
            {"scenarios": {"self_healing_share": 1.5}},
            {"scenarios": {"colour": "blue"}},
            {"confounders": {"traffic_spike_factor": [0.5, 2]}},
            {"confounders": {"batch_job_service_share": 2}},
            {"confounders": {"surprise": 1}},
            {"sampling": {"late_rate": 0.5}},
            {"sampling": {"jitter_ms": 7_500}},  # half of the 15 s interval
        ):
            with self.subTest(config=bad), self.assertRaises(ConfigError):
                FleetConfig.from_dict(bad)

    def test_unknown_keys_are_rejected(self):
        with self.assertRaises(ConfigError):
            FleetConfig.from_dict({"fleet": {"colour": "blue"}})
        with self.assertRaises(ConfigError):
            FleetConfig.from_dict({"surprise": 1})

    def test_invalid_values_are_rejected(self):
        for kwargs in (
            {"services": 0},
            {"services": 36},
            {"interval_seconds": 7},
            {"drop_rate": 1.0},
            {"environment": "production"},
            {"instances_per_service": 0},
            {"duplicate_rate": -0.1},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigError):
                FleetConfig(**kwargs)

    def test_config_hash_covers_the_scenarios(self):
        on = FleetConfig(scenarios=ScenarioConfig(incidents_per_day=10))
        self.assertNotEqual(on.sha256(), FleetConfig().sha256())

    def test_config_hash_changes_with_config(self):
        self.assertNotEqual(FleetConfig(seed=1).sha256(), FleetConfig(seed=2).sha256())
        self.assertEqual(FleetConfig(seed=1).sha256(), FleetConfig(seed=1).sha256())


if __name__ == "__main__":
    unittest.main()
