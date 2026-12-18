"""Contract tests: the simulator's payloads must satisfy libs/telemetry-contracts (spec 8.1).

The same files are reused by the Java gateway tests in stage 2, so both sides test one contract.
"""

import json
import re
import unittest
from datetime import UTC, datetime, timedelta

import helpers

from fleet_sim.config import FleetConfig
from fleet_sim.live import LiveRunner
from fleet_sim.model import FleetModel


class ContractFilesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.validator = helpers.make_validator()
        cls.valid = helpers.load_json(helpers.VALID_EXAMPLE)
        cls.cases = helpers.load_json(helpers.INVALID_CASES)["cases"]

    def test_schema_is_itself_valid(self):
        from jsonschema import Draft202012Validator

        Draft202012Validator.check_schema(helpers.load_json(helpers.SCHEMA_PATH))

    def test_patterns_use_the_ecma_end_of_text(self):
        self.assertEqual(helpers.ecma_anchors("^[a-z]{0,3}$"), r"^[a-z]{0,3}\Z")
        self.assertEqual(helpers.ecma_anchors(r"^a\$b$"), r"^a\$b\Z")  # an escaped $ is a literal dollar
        self.assertEqual(helpers.ecma_anchors("^[$]+$"), r"^[$]+\Z")  # inside [...] too
        doc = helpers.load_json(helpers.VALID_EXAMPLE)
        doc["events"][0]["resource"]["instanceId"] = "checkout-api-07\n"
        self.assertTrue(
            list(self.validator.iter_errors(doc)), "a trailing newline is not the end of the text"
        )

    def test_valid_example_passes(self):
        errors = list(self.validator.iter_errors(self.valid))
        self.assertEqual([e.message for e in errors], [])

    def test_batch_size_limit_is_100_events(self):
        import copy

        def batch_of(n):
            doc = copy.deepcopy(self.valid)
            doc["events"] = [copy.deepcopy(self.valid["events"][0]) for _ in range(n)]
            return doc

        self.assertEqual(list(self.validator.iter_errors(batch_of(100))), [])
        self.assertTrue(list(self.validator.iter_errors(batch_of(101))))

    def test_every_invalid_case_is_rejected_by_the_expected_layer(self):
        now = datetime.now(UTC)
        base = helpers.load_json(helpers.VALID_EXAMPLE)
        # make the base fresh so only the case's own change can trigger the 24 h / 5 min rule
        base["agent"]["sentAt"] = helpers.iso_ms_dt(now)
        base["events"][0]["timestamp"] = helpers.iso_ms_dt(now - timedelta(seconds=30))
        self.assertEqual(list(self.validator.iter_errors(base)), [])
        self.assertEqual(helpers.semantic_errors(base["events"][0], now), [])

        for case in self.cases:
            with self.subTest(case=case["name"]):
                doc = helpers.apply_case(base, case, now)
                schema_errors = list(self.validator.iter_errors(doc))
                if case["expect"] == "SCHEMA":
                    self.assertTrue(schema_errors, "schema should reject this document")
                else:
                    self.assertEqual([e.message for e in schema_errors], [], "schema should accept it")
                    self.assertIn(case["code"], helpers.semantic_errors(doc["events"][0], now))


class SimulatorPayloadTests(unittest.TestCase):
    def test_generated_batches_validate_against_the_schema_and_rules(self):
        validator = helpers.make_validator()
        cfg = FleetConfig(services=5, instances_per_service=10)
        runner = LiveRunner(FleetModel(cfg), url="http://unused.invalid", speed=1.0)
        now = datetime.now(UTC)
        tick = int(now.timestamp()) // 15 * 15
        seen_ids = set()
        for s in range(cfg.services):
            batch = runner.build_batch(s, tick)
            self.assertEqual(list(validator.iter_errors(batch)), [], batch["agent"]["agentId"])
            self.assertLessEqual(len(batch["events"]), 100)
            self.assertEqual(batch["agent"]["agentId"], cfg.agent_id(s))
            for event in batch["events"]:
                self.assertRegex(event["timestamp"], helpers.ISO_MS)
                self.assertEqual(helpers.semantic_errors(event, now + timedelta(seconds=15)), [])
                self.assertEqual(
                    event["resource"]["serviceName"], batch["events"][0]["resource"]["serviceName"]
                )
                seen_ids.add(event["eventId"])
        self.assertEqual(len(seen_ids), 50)  # 5 services x 10 instances, all distinct

    def test_batch_timestamps_fall_inside_their_interval(self):
        cfg = FleetConfig(services=1, instances_per_service=10)
        runner = LiveRunner(FleetModel(cfg), url="http://unused.invalid", speed=1.0)
        tick = 1_800_000_000 // 15 * 15
        batch = runner.build_batch(0, tick)
        for event in batch["events"]:
            ts = helpers.parse_ts(event["timestamp"]).timestamp()
            self.assertGreaterEqual(ts, tick)
            self.assertLess(ts, tick + 15)
        sent_at = helpers.parse_ts(batch["agent"]["sentAt"]).timestamp()
        self.assertEqual(sent_at, tick + 15)


class RawEventContractTests(unittest.TestCase):
    """The Kafka record of telemetry.raw.v1 = one batch event + receivedAt, agentId, batchId (spec 8.3)."""

    def test_raw_event_schema_is_valid_and_example_passes(self):
        from jsonschema import Draft202012Validator, FormatChecker

        schema = helpers.load_json(helpers.RAW_EVENT_SCHEMA_PATH)
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema, format_checker=FormatChecker())
        example = helpers.load_json(helpers.RAW_EVENT_EXAMPLE)
        self.assertEqual([e.message for e in validator.iter_errors(example)], [])
        for extra in ("receivedAt", "agentId", "batchId"):
            broken = dict(example)
            del broken[extra]
            self.assertTrue(list(validator.iter_errors(broken)), f"{extra} must be required")

    def test_event_fields_are_identical_to_the_batch_schema(self):
        batch = helpers.load_json(helpers.SCHEMA_PATH)
        raw = helpers.load_json(helpers.RAW_EVENT_SCHEMA_PATH)
        event = batch["$defs"]["event"]
        for name, definition in event["properties"].items():
            self.assertEqual(raw["properties"][name], definition, name)
        self.assertEqual(set(raw["required"]), set(event["required"]) | {"receivedAt", "agentId", "batchId"})
        for name in ("identifier", "nonNegative", "percent"):
            self.assertEqual(raw["$defs"][name], batch["$defs"][name], name)


class ScoredEventContractTests(unittest.TestCase):
    """Kafka record of telemetry.scored.v1 = one raw record + prediction + scoredAt (spec 8.3, FR-DET-03)."""

    def test_scored_event_schema_is_valid_and_example_passes(self):
        from jsonschema import Draft202012Validator, FormatChecker

        schema = helpers.load_json(helpers.SCORED_EVENT_SCHEMA_PATH)
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema, format_checker=FormatChecker())
        example = helpers.load_json(helpers.SCORED_EVENT_EXAMPLE)
        self.assertEqual([e.message for e in validator.iter_errors(example)], [])
        broken = json.loads(json.dumps(example))
        broken["prediction"]["probability"] = 1.5
        self.assertTrue(list(validator.iter_errors(broken)), "probability must stay in [0, 1]")
        for field in ("prediction", "scoredAt"):
            broken = dict(example)
            del broken[field]
            self.assertTrue(list(validator.iter_errors(broken)), f"{field} must be required")

    def test_raw_fields_are_identical_to_the_raw_schema(self):
        raw = helpers.load_json(helpers.RAW_EVENT_SCHEMA_PATH)
        scored = helpers.load_json(helpers.SCORED_EVENT_SCHEMA_PATH)
        for name, definition in raw["properties"].items():
            self.assertEqual(scored["properties"][name], definition, name)
        self.assertEqual(set(scored["required"]), set(raw["required"]) | {"prediction", "scoredAt"})
        self.assertEqual(scored["$defs"], raw["$defs"])


class RejectedEventContractTests(unittest.TestCase):
    """Record of telemetry.rejected.v1: one 202 rejections entry + agentId, batchId, receivedAt, event."""

    @classmethod
    def setUpClass(cls):
        from jsonschema import Draft202012Validator, FormatChecker

        cls.schema = helpers.load_json(helpers.REJECTED_EVENT_SCHEMA_PATH)
        Draft202012Validator.check_schema(cls.schema)
        cls.validator = Draft202012Validator(cls.schema, format_checker=FormatChecker())
        cls.example = helpers.load_json(helpers.REJECTED_EVENT_EXAMPLE)

    def errors(self, doc):
        return [e.message for e in self.validator.iter_errors(doc)]

    def test_example_passes_and_every_field_is_required(self):
        self.assertEqual(self.errors(self.example), [])
        # spec 8.1 rejections entry + the raw record's additions + the event fragment of spec 8.3
        expected = {"index", "eventId", "code", "message", "agentId", "batchId", "receivedAt", "event"}
        self.assertEqual(set(self.schema["required"]), expected)
        for field in expected:
            broken = dict(self.example)
            del broken[field]
            self.assertTrue(self.errors(broken), f"{field} must be required")

    def test_untrusted_parts_may_be_anything_the_agent_sent(self):
        for event, event_id in (("not an object", None), ([1, 2], "not-a-uuid"), (None, None)):
            doc = dict(self.example, event=event, eventId=event_id, code="SCHEMA_VIOLATION")
            self.assertEqual(self.errors(doc), [], repr(event))

    def test_trusted_parts_are_checked(self):
        for field, value in (
            ("index", 100),
            ("code", "UNKNOWN_CODE"),
            ("agentId", "bad agent"),
            ("batchId", "x"),
        ):
            self.assertTrue(self.errors(dict(self.example, **{field: value})), f"{field}={value!r} must fail")

    def test_codes_are_those_of_the_contract_readme(self):
        readme = helpers.CONTRACTS_README.read_text(encoding="utf-8")
        section = readme.split("## What JSON Schema cannot check", 1)[1].split("\n## ", 1)[0]
        documented = set(re.findall(r"\|\s*`([A-Z_]+)`\s*\|", section))
        self.assertEqual(set(self.schema["properties"]["code"]["enum"]), documented)

    def test_shared_fields_are_defined_as_in_the_raw_schema(self):
        raw = helpers.load_json(helpers.RAW_EVENT_SCHEMA_PATH)

        def without_description(d):
            return {k: v for k, v in d.items() if k != "description"}

        for name in ("agentId", "batchId", "receivedAt"):
            self.assertEqual(
                without_description(self.schema["properties"][name]),
                without_description(raw["properties"][name]),
                name,
            )
        self.assertEqual(self.schema["$defs"]["identifier"], raw["$defs"]["identifier"])


class GroundTruthIncidentContractTests(unittest.TestCase):
    """One line of incidents.jsonl (FR-SIM-04, spec 9.1-9.2): schema + rules of fleet_sim.groundtruth."""

    @classmethod
    def setUpClass(cls):
        from jsonschema import Draft202012Validator

        Draft202012Validator.check_schema(helpers.load_json(helpers.INCIDENT_SCHEMA_PATH))
        cls.validator = helpers.make_validator(helpers.INCIDENT_SCHEMA_PATH)
        cls.example = helpers.load_json(helpers.INCIDENT_EXAMPLE)

    def schema_errors(self, doc):
        return [e.message for e in self.validator.iter_errors(doc)]

    def changed(self, **fields):
        doc = json.loads(json.dumps(self.example))
        doc.update(fields)
        return doc

    def test_example_passes_schema_and_rules(self):
        from fleet_sim.groundtruth import rule_errors

        self.assertEqual(self.schema_errors(self.example), [])
        self.assertEqual(rule_errors(self.example), [])

    def test_schema_rejects_broken_records(self):
        for name, doc in (
            ("unknown scenario", self.changed(scenario="S8")),
            ("bad id", self.changed(incidentId="inc-1")),
            ("no instances", self.changed(instances=[])),
            ("offset time", self.changed(onset="2026-01-01T11:00:00.000+01:00")),
            ("no milliseconds", self.changed(recovery="2026-01-01T10:31:00Z")),
            ("ramp too short", self.changed(rampSeconds=30)),
            ("extra field", self.changed(severity="high")),
        ):
            self.assertTrue(self.schema_errors(doc), name)
        for field in self.example:
            broken = dict(self.example)
            del broken[field]
            self.assertTrue(self.schema_errors(broken), f"{field} must be required")

    def test_rules_reject_what_the_schema_cannot_see(self):
        from fleet_sim.groundtruth import rule_errors

        one = self.example["instances"][:1]
        late_failure = json.loads(json.dumps(one))
        late_failure[0]["failure"] = "2026-01-01T10:40:00.000Z"  # after this instance's recovery
        s2 = {"scenario": "S2", "scenarioName": "cpu_runaway", "incidentId": "S2-20260101-0007"}
        cases = {  # name -> (record, expected error text)
            "failure after recovery": (
                self.changed(
                    **s2,
                    instances=late_failure,
                    failure=late_failure[0]["failure"],
                    recovery=one[0]["recovery"],
                ),
                "onset < failure < recovery",
            ),
            "self-healing with failure": (
                self.changed(selfHealing=True),
                "self-healing incident has no failure",
            ),
            "failure missing": (self.changed(failure=None), "failure missing"),
            "S7 on one service": (
                self.changed(instances=self.example["instances"][:2]),
                "at least 2 services",
            ),
            "S1 on three instances": (
                self.changed(scenario="S1", scenarioName="memory_leak", incidentId="S1-20260101-0007"),
                "exactly one instance",
            ),
            "name of another scenario": (self.changed(scenarioName="memory_leak"), "does not belong"),
            "ramp outside S7 range": (self.changed(rampSeconds=300), "rampSeconds"),
            "onset not the earliest": (
                self.changed(onset="2026-01-01T09:00:00.000Z"),
                "earliest instance onset",
            ),
            "instance twice": (
                self.changed(instances=[*self.example["instances"], self.example["instances"][0]]),
                "listed twice",
            ),
            "S2 on another service": (
                self.changed(**s2, serviceName="cart-api", instances=one, recovery=one[0]["recovery"]),
                "must belong to serviceName",
            ),
        }
        for name, (doc, expected) in cases.items():
            with self.subTest(case=name):
                self.assertEqual(self.schema_errors(doc), [], "schema accepts it")
                errors = rule_errors(doc)
                self.assertTrue(any(expected in e for e in errors), f"expected '{expected}' in {errors}")

    def test_readme_ramp_ranges_match_the_code(self):
        from fleet_sim.groundtruth import SCENARIOS

        readme = helpers.CONTRACTS_README.read_text(encoding="utf-8")
        line = next(x for x in readme.splitlines() if "`rampSeconds` lies in" in x)
        line += next(x for x in readme.splitlines()[readme.splitlines().index(line) + 1 :])
        documented = {
            m.group(1): (int(m.group(2)) * 60, int(m.group(3)) * 60)
            for m in re.finditer(r"(S[1-7]) (\d+)-(\d+)", line)
        }
        self.assertEqual(documented, {k: (s.ramp_min_s, s.ramp_max_s) for k, s in SCENARIOS.items()})
        schema = helpers.load_json(helpers.INCIDENT_SCHEMA_PATH)
        self.assertEqual(schema["properties"]["scenario"]["enum"], list(SCENARIOS))
        self.assertEqual(schema["properties"]["scenarioName"]["enum"], [s.name for s in SCENARIOS.values()])


class DetectionOpenApiContractTests(unittest.TestCase):
    """POST /v1/predict (spec 8.2, FR-DET-05): valid OpenAPI 3.1, reusing the event and prediction."""

    @classmethod
    def setUpClass(cls):
        from openapi_spec_validator.readers import read_from_filename

        cls.spec, cls.base_uri = read_from_filename(str(helpers.DETECTION_OPENAPI_PATH))

    def resolved(self, name):
        """A component schema with its references into libs/telemetry-contracts/schemas inlined."""
        doc = json.loads(json.dumps(self.spec["components"]["schemas"][name]))
        batch = helpers.load_json(helpers.SCHEMA_PATH)
        scored = helpers.load_json(helpers.SCORED_EVENT_SCHEMA_PATH)

        def inline(node):
            if isinstance(node, dict):
                ref = node.get("$ref", "")
                if ref == "../schemas/telemetry-batch.1.0.json#/$defs/event":
                    return {"$ref": "#/$defs/event"}
                if ref == "../schemas/telemetry-scored-event.1.0.json#/properties/prediction":
                    return scored["properties"]["prediction"]
                if ref.startswith("#/components/schemas/"):
                    target = self.spec["components"]["schemas"][ref.rsplit("/", 1)[1]]
                    return inline({**target, **{k: v for k, v in node.items() if k != "$ref"}})
                return {k: inline(v) for k, v in node.items()}
            if isinstance(node, list):
                return [inline(v) for v in node]
            return node

        out = inline(doc)
        out["$defs"] = batch["$defs"]
        return out

    def test_document_is_valid_openapi_3_1(self):
        from openapi_spec_validator import OpenAPIV31SpecValidator

        errors = list(OpenAPIV31SpecValidator(self.spec, base_uri=self.base_uri).iter_errors())
        self.assertEqual([e.message for e in errors], [])

    def test_request_takes_1_to_100_events_of_the_ingest_contract(self):
        from jsonschema import Draft202012Validator, FormatChecker

        validator = Draft202012Validator(self.resolved("PredictRequest"), format_checker=FormatChecker())
        event = helpers.load_json(helpers.VALID_EXAMPLE)["events"][0]
        self.assertEqual(list(validator.iter_errors({"events": [event] * 100})), [])
        self.assertTrue(list(validator.iter_errors({"events": [event] * 101})))
        self.assertTrue(list(validator.iter_errors({"events": []})))
        broken = json.loads(json.dumps(event))
        broken["metrics"]["cpuUsagePercent"] = 150
        self.assertTrue(list(validator.iter_errors({"events": [broken]})))

    def test_response_carries_the_prediction_of_the_scored_record(self):
        from jsonschema import Draft202012Validator, FormatChecker

        validator = Draft202012Validator(self.resolved("PredictResponse"), format_checker=FormatChecker())
        prediction = helpers.load_json(helpers.SCORED_EVENT_EXAMPLE)["prediction"]
        good = {
            "scoredAt": "2026-11-30T12:00:00.000Z",
            "predictions": [{"eventId": "0192f3a4-5b6c-7d8e-9f01-23456789abcd", "prediction": prediction}],
        }
        self.assertEqual(list(validator.iter_errors(good)), [])
        good["predictions"][0]["prediction"] = dict(prediction, probability=2.0)
        self.assertTrue(list(validator.iter_errors(good)))

    def test_model_info_describes_a_verified_artefact(self):
        from jsonschema import Draft202012Validator, FormatChecker

        validator = Draft202012Validator(self.resolved("ModelInfo"), format_checker=FormatChecker())
        info = {
            "name": "telemetry-anomaly",
            "version": "1.0.0-rc.1",
            "status": "STAGED",
            "featureSetVersion": "v1",
            "threshold": 0.054,
            "episodePolicy": {"openK": 10, "openN": 12, "closeN": 8},
            "libraries": {"scikit-learn": "1.10.0"},
            "files": {"pipeline.joblib": "0" * 64},
            "loadedAt": "2026-12-17T12:00:00.000Z",
        }
        self.assertEqual(list(validator.iter_errors(info)), [])
        self.assertTrue(list(validator.iter_errors(dict(info, status="RETIRED"))))
        self.assertTrue(list(validator.iter_errors(dict(info, files={"pipeline.joblib": "abc"}))))
        self.assertTrue(list(validator.iter_errors({k: v for k, v in info.items() if k != "episodePolicy"})))
        self.assertTrue(
            list(validator.iter_errors(dict(info, episodePolicy={"openK": 0, "openN": 5, "closeN": 8})))
        )


class AnomalyEpisodeContractTests(unittest.TestCase):
    """Record of anomaly.episode.v1 (spec 8.3, FR-DET-04): ids, type, subject, times, peak, explanation[3]."""

    @classmethod
    def setUpClass(cls):
        from jsonschema import Draft202012Validator, FormatChecker

        cls.schema = helpers.load_json(helpers.EPISODE_SCHEMA_PATH)
        Draft202012Validator.check_schema(cls.schema)
        cls.validator = Draft202012Validator(cls.schema, format_checker=FormatChecker())
        cls.example = helpers.load_json(helpers.EPISODE_EXAMPLE)

    def errors(self, doc):
        return [e.message for e in self.validator.iter_errors(doc)]

    def changed(self, **fields):
        doc = json.loads(json.dumps(self.example))
        doc.update(fields)
        return doc

    def test_example_passes_and_spec_fields_are_required(self):
        self.assertEqual(self.errors(self.example), [])
        # spec 8.3: episodeId, type, subject, openedAt, closedAt, peakProbability, explanation[3]
        for field in (
            "episodeId",
            "type",
            "subject",
            "openedAt",
            "closedAt",
            "peakProbability",
            "explanation",
        ):
            self.assertIn(field, self.schema["required"], field)
            broken = dict(self.example)
            del broken[field]
            self.assertTrue(self.errors(broken), f"{field} must be required")

    def test_types_and_closed_at(self):
        for kind in ("OPENED", "UPDATED", "CLOSED"):
            self.assertEqual(self.errors(self.changed(type=kind)), [], kind)
        self.assertTrue(self.errors(self.changed(type="REOPENED")))
        self.assertEqual(self.errors(self.changed(type="CLOSED", closedAt="2026-10-12T09:30:00.000Z")), [])
        self.assertTrue(self.errors(self.changed(closedAt="yesterday")))

    def test_explanation_has_exactly_three_entries(self):
        three = self.example["explanation"]
        self.assertTrue(self.errors(self.changed(explanation=three[:2])))
        self.assertTrue(self.errors(self.changed(explanation=[*three, three[0]])))
        self.assertTrue(self.errors(self.changed(explanation=[dict(three[0], extra=1), *three[1:]])))

    def test_probability_and_ids_are_checked(self):
        self.assertTrue(self.errors(self.changed(peakProbability=1.5)))
        self.assertTrue(self.errors(self.changed(episodeId="episode-1")))
        self.assertTrue(self.errors(self.changed(samples=0)))

    def test_subject_is_the_resource_of_the_raw_event(self):
        raw = helpers.load_json(helpers.RAW_EVENT_SCHEMA_PATH)
        subject = dict(self.schema["properties"]["subject"])
        del subject["description"]
        self.assertEqual(subject, raw["properties"]["resource"])
        self.assertEqual(self.schema["$defs"]["identifier"], raw["$defs"]["identifier"])

    def test_model_fields_match_the_scored_prediction(self):
        scored = helpers.load_json(helpers.SCORED_EVENT_SCHEMA_PATH)["properties"]["prediction"]["properties"]

        def without_description(d):
            return {k: v for k, v in d.items() if k != "description"}

        model = self.schema["properties"]["model"]["properties"]
        for name in ("featureSetVersion", "threshold"):
            self.assertEqual(without_description(model[name]), without_description(scored[name]), name)
        self.assertEqual(model["modelVersion"], {"$ref": "#/$defs/identifier"})


class AnalyticsOpenApiContractTests(unittest.TestCase):
    """The query API contract (spec 8.2) must be valid OpenAPI 3.1 (spec 14.4 stage 1)."""

    @classmethod
    def setUpClass(cls):
        from openapi_spec_validator.readers import read_from_filename

        cls.spec, _ = read_from_filename(str(helpers.ANALYTICS_OPENAPI_PATH))

    def test_document_is_valid_openapi_3_1(self):
        from openapi_spec_validator import OpenAPIV31SpecValidator

        errors = list(OpenAPIV31SpecValidator(self.spec).iter_errors())
        self.assertEqual([e.message for e in errors], [])

    def test_validator_rejects_a_broken_document(self):
        from openapi_spec_validator import OpenAPIV31SpecValidator

        broken = json.loads(json.dumps(self.spec))
        del broken["info"]  # required by OpenAPI 3.1
        self.assertTrue(list(OpenAPIV31SpecValidator(broken).iter_errors()))
        broken = json.loads(json.dumps(self.spec))
        broken["components"]["schemas"]["Series"]["required"] = "points"  # must be an array
        self.assertTrue(list(OpenAPIV31SpecValidator(broken).iter_errors()))

    def test_metric_names_are_those_of_the_ingest_contract(self):
        batch = helpers.load_json(helpers.SCHEMA_PATH)
        ingest_metrics = set(batch["$defs"]["event"]["properties"]["metrics"]["properties"])
        params = self.spec["paths"]["/api/v1/analytics/instances/{instanceId}/series"]["get"]["parameters"]
        metric = next(p for p in params if p["name"] == "metric")
        self.assertEqual(set(metric["schema"]["enum"]), ingest_metrics)

    def test_every_endpoint_of_spec_8_2_is_present(self):
        # spec 8.2 analytics rows; /stream/live (FR-ANA-04) arrives with the dashboard's SSE in week 16
        expected = {
            "/api/v1/analytics/summary",
            "/api/v1/analytics/services",
            "/api/v1/analytics/services/{service}/series",
            "/api/v1/analytics/instances/{instanceId}/series",
            "/api/v1/analytics/anomalies",
            "/api/v1/analytics/top",
        }
        self.assertEqual(set(self.spec["paths"]), expected)

    def test_series_are_capped_at_2000_points(self):
        # FR-ANA-03: hard limit of 2,000 points per series, in the parameter and in every response array
        self.assertEqual(self.spec["components"]["parameters"]["MaxPoints"]["schema"]["maximum"], 2000)
        schemas = self.spec["components"]["schemas"]
        for name in ("Series", "ServiceSeries"):
            self.assertEqual(schemas[name]["properties"]["points"]["maxItems"], 2000, name)
        self.assertEqual(schemas["AnomalyCounts"]["properties"]["counts"]["maxItems"], 2000)

    def test_instance_series_stays_backward_compatible(self):
        # 0.1.0 clients read these fields; 1.0.0 may only add optional ones
        series = self.spec["components"]["schemas"]["Series"]
        self.assertEqual(
            set(series["required"]), {"instanceId", "metric", "from", "to", "points", "truncated"}
        )
        point = series["properties"]["points"]["items"]
        self.assertEqual(set(point["required"]), {"time", "value", "anomalyProb", "isAnomaly"})

    def test_every_successful_read_has_an_etag_and_a_304(self):
        # FR-ANA-06
        for path, item in self.spec["paths"].items():
            responses = item["get"]["responses"]
            self.assertIn("ETag", responses["200"].get("headers", {}), path)
            self.assertIn("304", responses, path)


if __name__ == "__main__":
    unittest.main()


def _validator(path):
    from jsonschema import Draft202012Validator, FormatChecker

    schema = helpers.load_json(path)
    Draft202012Validator.check_schema(schema)
    return schema, Draft202012Validator(schema, format_checker=FormatChecker())


STATES = ["OPEN", "ACKNOWLEDGED", "RESOLVED", "FALSE_POSITIVE", "SUPPRESSED"]  # spec 7.5


class AlertStateChangedContractTests(unittest.TestCase):
    """Record of alert.state-changed.v1 (spec 8.3: alert ID, from-state, to-state, actor, reason)."""

    @classmethod
    def setUpClass(cls):
        cls.schema, cls.validator = _validator(helpers.ALERT_CHANGED_SCHEMA_PATH)
        cls.example = helpers.load_json(helpers.ALERT_CHANGED_EXAMPLE)

    def errors(self, doc):
        return [e.message for e in self.validator.iter_errors(doc)]

    def changed(self, **fields):
        return dict(json.loads(json.dumps(self.example)), **fields)

    def test_example_passes_and_spec_fields_are_required(self):
        self.assertEqual(self.errors(self.example), [])
        for field in ("alertId", "fromState", "toState", "actor", "reason", "timelineId", "at"):
            self.assertIn(field, self.schema["required"], field)
            broken = dict(self.example)
            del broken[field]
            self.assertTrue(self.errors(broken), f"{field} must be required")

    def test_states_are_those_of_the_state_machine(self):
        self.assertEqual(self.schema["$defs"]["state"]["enum"], STATES)
        self.assertEqual(
            self.errors(self.changed(fromState=None, toState="OPEN", eventType="AlertRaised")), []
        )
        self.assertTrue(self.errors(self.changed(toState="CLOSED")))
        self.assertTrue(self.errors(self.changed(fromState="REOPENED")))

    def test_ids_and_subject_are_checked(self):
        self.assertTrue(self.errors(self.changed(alertId="alert-1")))
        self.assertTrue(self.errors(self.changed(timelineId=0)))
        self.assertTrue(self.errors(self.changed(subject={"serviceName": "checkout-api"})))
        self.assertTrue(self.errors(self.changed(severity="INFO")))

    def test_identifier_is_the_one_of_the_episode(self):
        episode = helpers.load_json(helpers.EPISODE_SCHEMA_PATH)
        self.assertEqual(self.schema["$defs"]["identifier"], episode["$defs"]["identifier"])


class FeedbackLabelContractTests(unittest.TestCase):
    """Record of feedback.label.v1 (spec 8.3: instance, time range, corrected label, alert ID, actor role)."""

    @classmethod
    def setUpClass(cls):
        cls.schema, cls.validator = _validator(helpers.FEEDBACK_SCHEMA_PATH)
        cls.example = helpers.load_json(helpers.FEEDBACK_EXAMPLE)

    def errors(self, doc):
        return [e.message for e in self.validator.iter_errors(doc)]

    def changed(self, **fields):
        return dict(json.loads(json.dumps(self.example)), **fields)

    def test_example_passes_and_spec_fields_are_required(self):
        self.assertEqual(self.errors(self.example), [])
        for field in ("subject", "from", "to", "label", "alertId", "actorRole"):
            self.assertIn(field, self.schema["required"], field)
            broken = dict(self.example)
            del broken[field]
            self.assertTrue(self.errors(broken), f"{field} must be required")

    def test_label_is_binary_like_the_dataset(self):
        self.assertEqual(self.errors(self.changed(label=1, source="CONFIRMED")), [])
        for wrong in (2, -1, "0", True):
            self.assertTrue(self.errors(self.changed(label=wrong)), repr(wrong))

    def test_role_and_range_are_checked(self):
        self.assertTrue(self.errors(self.changed(actorRole="VIEWER")))
        self.assertTrue(self.errors(self.changed(to="later")))


class AlertingOpenApiContractTests(unittest.TestCase):
    """The alerting API (spec 8.2, FR-ALR-03, 07) must be valid OpenAPI 3.1 and agree with the records."""

    @classmethod
    def setUpClass(cls):
        from openapi_spec_validator.readers import read_from_filename

        cls.spec, _ = read_from_filename(str(helpers.ALERTING_OPENAPI_PATH))
        cls.schemas = cls.spec["components"]["schemas"]

    def test_document_is_valid_openapi_3_1(self):
        from openapi_spec_validator import OpenAPIV31SpecValidator

        errors = list(OpenAPIV31SpecValidator(self.spec).iter_errors())
        self.assertEqual([e.message for e in errors], [])

    def test_paths_of_spec_8_2(self):
        paths = self.spec["paths"]
        self.assertEqual(set(paths["/api/v1/alerts"]), {"get"})
        names = {p["name"] for p in paths["/api/v1/alerts"]["get"]["parameters"]}
        self.assertLessEqual({"state", "service", "cursor"}, names)
        for path in ("/api/v1/alerts/{alertId}/acknowledge", "/api/v1/alerts/{alertId}/override"):
            self.assertIn("post", paths[path], path)
        self.assertEqual(set(paths["/api/v1/suppressions"]), {"get", "post"})
        self.assertIn("delete", paths["/api/v1/suppressions/{ruleId}"])
        self.assertIn(
            "text/event-stream", paths["/api/v1/alerts/stream"]["get"]["responses"]["200"]["content"]
        )

    def test_states_and_limits_match_the_spec(self):
        record = helpers.load_json(helpers.ALERT_CHANGED_SCHEMA_PATH)
        self.assertEqual(self.schemas["State"]["enum"], record["$defs"]["state"]["enum"])
        self.assertEqual(self.schemas["Severity"]["enum"], record["properties"]["severity"]["enum"])
        self.assertEqual(
            self.schemas["OverrideRequest"]["properties"]["type"]["enum"], ["FALSE_POSITIVE", "CONFIRMED"]
        )
        self.assertEqual(self.schemas["OverrideRequest"]["properties"]["reason"]["minLength"], 5)
        ttl = self.schemas["SuppressionRequest"]["properties"]["ttlMinutes"]
        self.assertEqual((ttl["minimum"], ttl["maximum"]), (15, 7 * 24 * 60))  # 15 min .. 7 days
        feedback = helpers.load_json(helpers.FEEDBACK_SCHEMA_PATH)
        self.assertEqual(feedback["properties"]["source"]["enum"], ["FALSE_POSITIVE", "CONFIRMED"])
