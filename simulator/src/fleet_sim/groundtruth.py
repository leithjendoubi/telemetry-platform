"""Ground truth of spec 9.1-9.2: the fault scenarios and the rules every incident record must follow.

The record shape is libs/telemetry-contracts/schemas/ground-truth-incident.1.0.json; `rule_errors` checks
what the schema cannot (contracts README, section "Ground truth"). The generator's tests and the evaluation
harness use it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

GRACE = timedelta(minutes=2)  # spec 9.2: first 2 min after onset are not labelled positive
RECOVERY_BUFFER = timedelta(minutes=10)  # spec 9.2: excluded after recovery


@dataclass(frozen=True)
class Scenario:
    id: str
    name: str
    ramp_min_s: int
    ramp_max_s: int


SCENARIOS: dict[str, Scenario] = {
    s.id: s
    for s in (
        Scenario("S1", "memory_leak", 10 * 60, 30 * 60),
        Scenario("S2", "cpu_runaway", 5 * 60, 20 * 60),
        Scenario("S3", "thread_pool_exhaustion", 5 * 60, 20 * 60),
        Scenario("S4", "disk_io_contention", 5 * 60, 25 * 60),
        Scenario("S5", "network_saturation", 5 * 60, 20 * 60),
        Scenario("S6", "slow_downstream", 5 * 60, 30 * 60),
        Scenario("S7", "cascading_failure", 10 * 60, 30 * 60),
    )
}


def _ts(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value.replace("Z", "+00:00"))


def rule_errors(doc: dict) -> list[str]:
    """Rules of an incident record that JSON Schema cannot express. Empty list = valid."""
    errors: list[str] = []
    scenario = SCENARIOS.get(doc["scenario"])
    if scenario is None:
        return [f"unknown scenario {doc['scenario']}"]
    if doc["scenarioName"] != scenario.name:
        errors.append(f"scenarioName {doc['scenarioName']} does not belong to {scenario.id}")
    if not doc["incidentId"].startswith(scenario.id + "-"):
        errors.append("incidentId must start with the scenario")
    if not scenario.ramp_min_s <= doc["rampSeconds"] <= scenario.ramp_max_s:
        errors.append(
            f"rampSeconds {doc['rampSeconds']} outside {scenario.ramp_min_s}..{scenario.ramp_max_s}"
        )

    healing = doc["selfHealing"]
    windows = [doc, *doc["instances"]]
    for i, w in enumerate(windows):
        where = "incident" if i == 0 else f"instance {w['instanceId']}"
        onset, failure, recovery = _ts(w["onset"]), _ts(w["failure"]), _ts(w["recovery"])
        if onset is None or recovery is None:
            errors.append(f"{where}: onset and recovery are required")
            continue
        if healing and failure is not None:
            errors.append(f"{where}: a self-healing incident has no failure")
        if not healing and failure is None:
            errors.append(f"{where}: failure missing")
        if failure is not None and not onset < failure < recovery:
            errors.append(f"{where}: needs onset < failure < recovery")
        if failure is None and not onset < recovery:
            errors.append(f"{where}: needs onset < recovery")

    instances = doc["instances"]
    if len({x["instanceId"] for x in instances}) != len(instances):
        errors.append("an instance is listed twice")
    services = {x["serviceName"] for x in instances}
    if scenario.id == "S7":
        if len(services) < 2:
            errors.append("S7 must affect at least 2 services")
        if doc["serviceName"] not in services:
            errors.append("S7 root service must be among the affected services")
    else:
        if len(instances) != 1:
            errors.append(f"{scenario.id} affects exactly one instance")
        elif instances[0]["serviceName"] != doc["serviceName"]:
            errors.append("the instance must belong to serviceName")

    onsets = [_ts(x["onset"]) for x in instances]
    recoveries = [_ts(x["recovery"]) for x in instances]
    failures = [f for f in (_ts(x["failure"]) for x in instances) if f is not None]
    if _ts(doc["onset"]) != min(o for o in onsets if o is not None):
        errors.append("incident onset must be the earliest instance onset")
    if _ts(doc["recovery"]) != max(r for r in recoveries if r is not None):
        errors.append("incident recovery must be the latest instance recovery")
    if failures and _ts(doc["failure"]) != min(failures):
        errors.append("incident failure must be the earliest instance failure")
    return errors
