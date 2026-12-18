"""Shared fixtures: a tiny dataset made by the real simulator (35 services x 1 instance x 2 days)."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest
from fleet_sim.config import FleetConfig
from fleet_sim.offline import generate_dataset

from telemetry_ml.data import Dataset

REPO = Path(__file__).resolve().parents[3]


@pytest.fixture(scope="session")
def tiny(tmp_path_factory: pytest.TempPathFactory) -> Dataset:
    cfg = FleetConfig.from_yaml(REPO / "simulator" / "configs" / "default.yaml")
    cfg = replace(cfg, instances_per_service=1)
    out = tmp_path_factory.mktemp("tiny")
    generate_dataset(cfg, out, date(2026, 12, 7), 2, "parquet", "TINY")
    return Dataset(out)


@pytest.fixture(scope="session")
def tiny4(tmp_path_factory: pytest.TempPathFactory) -> Dataset:
    """4 days of the same tiny fleet: enough for blocked folds (train 0-2, validation 3)."""
    cfg = FleetConfig.from_yaml(REPO / "simulator" / "configs" / "default.yaml")
    cfg = replace(cfg, instances_per_service=1)
    out = tmp_path_factory.mktemp("tiny4")
    generate_dataset(cfg, out, date(2026, 12, 7), 4, "parquet", "TINY4")
    return Dataset(out)


@pytest.fixture(scope="session")
def tiny5(tmp_path_factory: pytest.TempPathFactory) -> Dataset:
    """5 days of the tiny fleet: train 0-2, validation 3, test 4 (the ML gate, week 13)."""
    cfg = FleetConfig.from_yaml(REPO / "simulator" / "configs" / "default.yaml")
    cfg = replace(cfg, instances_per_service=1)
    out = tmp_path_factory.mktemp("tiny5")
    generate_dataset(cfg, out, date(2026, 12, 7), 5, "parquet", "TINY5")
    return Dataset(out)
