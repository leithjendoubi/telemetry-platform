"""Simulator configuration: the fleet model of spec 4.1, loaded from YAML."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any

import yaml

# 35 logical services (spec 4.1). Names match the identifier pattern ^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$
SERVICE_NAMES: tuple[str, ...] = (
    "checkout-api",
    "cart-api",
    "catalog-api",
    "search-api",
    "pricing-api",
    "inventory-api",
    "order-api",
    "payment-api",
    "shipping-api",
    "notification-api",
    "user-api",
    "auth-api",
    "profile-api",
    "review-api",
    "recommendation-api",
    "media-api",
    "upload-api",
    "email-worker",
    "sms-worker",
    "report-worker",
    "billing-api",
    "invoice-api",
    "tax-api",
    "fraud-api",
    "loyalty-api",
    "coupon-api",
    "wishlist-api",
    "analytics-ingest",
    "audit-api",
    "config-api",
    "gateway-edge",
    "session-api",
    "geo-api",
    "support-api",
    "returns-api",
)

SCENARIO_IDS = ("S1", "S2", "S3", "S4", "S5", "S6", "S7")


class ConfigError(ValueError):
    """The configuration file is invalid."""


def _check_range(name: str, value: tuple[float, float], low: float, high: float) -> None:
    if len(value) != 2 or not low <= value[0] <= value[1] <= high:
        raise ConfigError(f"{name} must be [min, max] with {low} <= min <= max <= {high}, got {list(value)}")


@dataclass(frozen=True)
class ScenarioConfig:
    """Fault injection of spec 9.1 (S1-S7). incidents_per_day = 0 switches it off (plain v0 fleet)."""

    incidents_per_day: float = 0.0  # whole fleet, mean of a Poisson draw per day
    self_healing_share: float = 0.15  # spec 9.1: about 15 % recover before any breach
    weights: dict[str, float] = field(default_factory=lambda: dict.fromkeys(SCENARIO_IDS, 1.0))
    hold_minutes: tuple[float, float] = (3.0, 10.0)  # time in failure before recovery starts
    recovery_minutes: tuple[float, float] = (2.0, 6.0)  # back to normal after the failure
    cascade_services: tuple[int, int] = (2, 3)  # S7: services affected, root included
    cascade_lag_minutes: tuple[float, float] = (2.0, 8.0)  # S7: delay per hop

    def validate(self) -> None:
        if not 0.0 <= self.incidents_per_day <= 5_000:
            raise ConfigError("scenarios.incidents_per_day must be in [0, 5000]")
        if not 0.0 <= self.self_healing_share <= 1.0:
            raise ConfigError("scenarios.self_healing_share must be in [0, 1]")
        unknown = set(self.weights) - set(SCENARIO_IDS)
        if unknown:
            raise ConfigError(f"scenarios.weights: unknown scenarios {sorted(unknown)} (allowed S1..S7)")
        if any(w < 0 for w in self.weights.values()) or (
            self.incidents_per_day > 0 and sum(self.weights.values()) <= 0
        ):
            raise ConfigError("scenarios.weights must be >= 0 and not all zero")
        _check_range("scenarios.hold_minutes", self.hold_minutes, 1.0, 60.0)
        _check_range("scenarios.recovery_minutes", self.recovery_minutes, 1.0, 60.0)
        _check_range("scenarios.cascade_services", self.cascade_services, 2, 5)
        _check_range("scenarios.cascade_lag_minutes", self.cascade_lag_minutes, 0.0, 30.0)


@dataclass(frozen=True)
class ConfounderConfig:
    """Benign events of spec 9.1 (B1-B3; B4 is the base model, B5 lives in `sampling`). 0 = off."""

    traffic_spikes_per_day: float = 0.0  # B1, whole fleet; one spike hits all instances of a service
    traffic_spike_factor: tuple[float, float] = (2.0, 5.0)
    traffic_spike_minutes: tuple[float, float] = (5.0, 30.0)
    deployments_per_day: float = 0.0  # B2, whole fleet; a rolling restart of every instance of a service
    deployment_minutes_per_instance: tuple[float, float] = (1.0, 3.0)
    batch_job_service_share: float = 0.0  # B3: share of services that run a nightly job on some instances
    batch_job_minutes: tuple[float, float] = (20.0, 40.0)
    batch_job_hours_utc: tuple[float, float] = (0.0, 5.0)  # the job starts inside this window

    def validate(self) -> None:
        for name in ("traffic_spikes_per_day", "deployments_per_day"):
            if not 0.0 <= getattr(self, name) <= 1_000:
                raise ConfigError(f"confounders.{name} must be in [0, 1000]")
        if not 0.0 <= self.batch_job_service_share <= 1.0:
            raise ConfigError("confounders.batch_job_service_share must be in [0, 1]")
        _check_range("confounders.traffic_spike_factor", self.traffic_spike_factor, 1.0, 10.0)
        _check_range("confounders.traffic_spike_minutes", self.traffic_spike_minutes, 1.0, 240.0)
        _check_range(
            "confounders.deployment_minutes_per_instance", self.deployment_minutes_per_instance, 0.25, 30.0
        )
        _check_range("confounders.batch_job_minutes", self.batch_job_minutes, 1.0, 240.0)
        _check_range("confounders.batch_job_hours_utc", self.batch_job_hours_utc, 0.0, 23.0)


@dataclass(frozen=True)
class FleetConfig:
    seed: int = 42
    services: int = 35
    instances_per_service: int = 10
    interval_seconds: int = 15
    environment: str = "prod"
    regions: tuple[str, ...] = ("eu-south-1", "eu-west-1", "eu-central-1")
    drop_rate: float = 0.0
    late_rate: float = 0.0  # B5: share of events the agent delivers late
    duplicate_rate: float = 0.0  # B5: share of events the agent delivers twice
    jitter_ms: int = 0  # B5: sensor jitter of the sampling time, +- this many ms
    agent_version: str = "1.0.0"
    api_key_template: str = "dev-{agent_id}"
    scenarios: ScenarioConfig = field(default_factory=ScenarioConfig)
    confounders: ConfounderConfig = field(default_factory=ConfounderConfig)

    def __post_init__(self) -> None:
        if not 1 <= self.services <= len(SERVICE_NAMES):
            raise ConfigError(f"services must be between 1 and {len(SERVICE_NAMES)}, got {self.services}")
        if not 1 <= self.instances_per_service <= 99:
            raise ConfigError("instances_per_service must be between 1 and 99")
        if not 1 <= self.interval_seconds <= 300 or 86_400 % self.interval_seconds != 0:
            raise ConfigError("interval_seconds must be 1..300 and divide 86400 evenly (e.g. 15)")
        if self.environment not in ("dev", "staging", "prod"):
            raise ConfigError("environment must be dev, staging or prod")
        if not self.regions:
            raise ConfigError("regions must not be empty")
        if not 0.0 <= self.drop_rate < 1.0:
            raise ConfigError("drop_rate must be in [0, 1)")
        for name in ("late_rate", "duplicate_rate"):
            if not 0.0 <= getattr(self, name) <= 0.1:
                raise ConfigError(f"{name} must be in [0, 0.1]")
        if not 0 <= self.jitter_ms < self.interval_seconds * 500:
            raise ConfigError("jitter_ms must be >= 0 and below half the sampling interval")
        self.scenarios.validate()
        self.confounders.validate()

    # ------------------------------------------------------------------ derived numbers
    @property
    def steps_per_day(self) -> int:
        return 86_400 // self.interval_seconds

    @property
    def instances(self) -> int:
        return self.services * self.instances_per_service

    @property
    def events_per_day(self) -> int:
        """Expected daily volume without dropped samples: 350 x 5,760 = 2,016,000 for the default fleet."""
        return self.instances * self.steps_per_day

    @property
    def events_per_second(self) -> float:
        return self.instances / self.interval_seconds

    def agent_id(self, service_idx: int) -> str:
        return f"agent-{SERVICE_NAMES[service_idx]}"

    def api_key(self, service_idx: int) -> str:
        return self.api_key_template.format(agent_id=self.agent_id(service_idx))

    # ------------------------------------------------------------------ serialisation
    def to_dict(self) -> dict[str, Any]:
        # JSON round trip: nested tuples become lists, exactly as the manifest stores them
        result: dict[str, Any] = json.loads(json.dumps(asdict(self)))
        return result

    def sha256(self) -> str:
        canonical = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> FleetConfig:
        """Accepts the nested YAML layout (fleet / sampling / agent) described in configs/default.yaml."""
        data = dict(data or {})
        fleet = dict(data.pop("fleet", {}) or {})
        sampling = dict(data.pop("sampling", {}) or {})
        agent = dict(data.pop("agent", {}) or {})
        scenarios = _section(data.pop("scenarios", {}), "scenarios")
        confounders = _section(data.pop("confounders", {}), "confounders")
        if data:
            raise ConfigError(f"unknown top-level keys: {sorted(data)}")

        kwargs: dict[str, Any] = {}
        _take(kwargs, fleet, ["seed", "services", "instances_per_service", "interval_seconds", "environment"])
        if "regions" in fleet:
            kwargs["regions"] = tuple(fleet.pop("regions"))
        _take(kwargs, sampling, ["drop_rate", "late_rate", "duplicate_rate", "jitter_ms"])
        if "version" in agent:
            kwargs["agent_version"] = agent.pop("version")
        _take(kwargs, agent, ["api_key_template"])
        for section, leftovers in (("fleet", fleet), ("sampling", sampling), ("agent", agent)):
            if leftovers:
                raise ConfigError(f"unknown keys in '{section}': {sorted(leftovers)}")
        kwargs["scenarios"] = _build(ScenarioConfig, scenarios, "scenarios")
        kwargs["confounders"] = _build(ConfounderConfig, confounders, "confounders")
        return cls(**kwargs)

    @classmethod
    def from_yaml(cls, path: str | Path) -> FleetConfig:
        with open(path, encoding="utf-8") as fh:
            return cls.from_dict(yaml.safe_load(fh) or {})


def _section(value: Any, name: str) -> dict[str, Any]:
    if value is None or value == {}:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"'{name}' must be a mapping of settings (see configs/default.yaml)")
    return dict(value)


def _build(cls: Any, values: dict[str, Any], section: str) -> Any:
    """Dataclass from a YAML mapping: unknown keys are errors, [a, b] lists become tuples."""
    known = {f.name for f in fields(cls)}
    unknown = set(values) - known
    if unknown:
        raise ConfigError(f"unknown keys in '{section}': {sorted(unknown)}")
    converted = {k: tuple(v) if isinstance(v, list) else v for k, v in values.items()}
    if "weights" in converted:
        converted["weights"] = {str(k): float(v) for k, v in dict(converted["weights"]).items()}
    try:
        return cls(**converted)
    except TypeError as exc:  # e.g. a string where a number belongs
        raise ConfigError(f"'{section}': {exc}") from exc


def _take(dest: dict[str, Any], source: dict[str, Any], keys: list[str]) -> None:
    for key in keys:
        if key in source:
            dest[key] = source.pop(key)
