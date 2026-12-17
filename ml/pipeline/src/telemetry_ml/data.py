"""Dataset access and the leakage-controlled splits of spec 9.3.

- Chronological split by day index of the dataset: days 1-6 train, day 7 validation, days 8-10 test.
- A 30-minute purge gap precedes every boundary: those rows belong to no split.
- An incident belongs to the split of its onset; its rows in a later split are dropped from that split
  ("incidents that straddle a boundary belong to the earlier split"). Incidents that started before the
  dataset (they cross its first midnight) belong to the first split.
- Unseen services: a seeded choice of 5 of the 35 services is excluded from training and validation and
  evaluated separately on the test days.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from pathlib import Path

import numpy as np
import numpy.typing as npt
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

DAY_MS = 86_400_000
METRICS = (
    "cpu_usage_pct",
    "mem_used_bytes",
    "mem_limit_bytes",
    "net_rx_bps",
    "net_tx_bps",
    "disk_read_bps",
    "disk_write_bps",
    "active_threads",
    "http_rps",
    "http_error_pct",
    "http_p95_ms",
    "gc_pause_ms_min",
)
TRUTH = ("label", "label_excluded", "scenario", "incident_id")
KEYS = ("event_time", "event_id", "instance_id", "service_name")


def to_ms(value: str | None) -> int | None:
    if value is None:
        return None
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


@dataclass(frozen=True)
class IncidentWindow:
    """One affected instance of one incident (spec 9.2 times, epoch ms)."""

    incident_id: str
    scenario: str
    instance_id: str
    service_name: str
    onset_ms: int
    failure_ms: int | None
    recovery_ms: int
    self_healing: bool


@dataclass(frozen=True)
class Incident:
    incident_id: str
    scenario: str
    self_healing: bool
    onset_ms: int
    failure_ms: int | None
    recovery_ms: int
    windows: tuple[IncidentWindow, ...]

    @staticmethod
    def from_record(r: dict) -> Incident:
        windows = tuple(
            IncidentWindow(
                r["incidentId"],
                r["scenario"],
                w["instanceId"],
                w["serviceName"],
                to_ms(w["onset"]) or 0,
                to_ms(w["failure"]),
                to_ms(w["recovery"]) or 0,
                r["selfHealing"],
            )
            for w in r["instances"]
        )
        return Incident(
            r["incidentId"],
            r["scenario"],
            r["selfHealing"],
            to_ms(r["onset"]) or 0,
            to_ms(r["failure"]),
            to_ms(r["recovery"]) or 0,
            windows,
        )


@dataclass(frozen=True)
class Dataset:
    """A simulator dataset directory (fleet_sim generate --out): manifest.json, incidents.jsonl, day files."""

    root: Path

    @cached_property
    def manifest(self) -> dict:
        return json.loads((self.root / "manifest.json").read_text(encoding="utf-8"))

    @property
    def manifest_sha256(self) -> str:
        """SHA-256 of manifest.json: recorded by every training run (spec 9.5)."""
        return hashlib.sha256((self.root / "manifest.json").read_bytes()).hexdigest()

    @property
    def start(self) -> date:
        return date.fromisoformat(self.manifest["dataset"]["start"])

    @property
    def days(self) -> list[date]:
        return [self.start + timedelta(days=i) for i in range(self.manifest["dataset"]["days"])]

    @property
    def start_ms(self) -> int:
        return int(datetime(self.start.year, self.start.month, self.start.day, tzinfo=UTC).timestamp() * 1000)

    @cached_property
    def incidents(self) -> list[Incident]:
        lines = (self.root / "incidents.jsonl").read_text(encoding="utf-8").splitlines()
        return [Incident.from_record(json.loads(line)) for line in lines if line.strip()]

    def day_file(self, day: date) -> Path:
        for f in self.manifest["files"]:
            if f["path"].startswith(f"date={day.isoformat()}/"):
                return self.root / f["path"]
        raise KeyError(f"no file for {day} in {self.root}")

    def read_day(self, day: date, columns: Iterable[str] | None = None) -> pd.DataFrame:
        """One day as a DataFrame with `t_ms` (epoch ms), sorted by instance then time."""
        cols = list(columns) if columns is not None else None
        if cols is not None and "event_time" not in cols:
            cols.append("event_time")
        if cols is not None and "instance_id" not in cols:
            cols.append("instance_id")
        table = pq.read_table(self.day_file(day), columns=cols)
        t_ms = table.column("event_time").cast(pa.timestamp("ms", tz="UTC")).cast(pa.int64()).to_numpy()
        frame = table.to_pandas()
        frame["t_ms"] = t_ms
        return frame.sort_values(["instance_id", "t_ms"], kind="stable").reset_index(drop=True)

    def read_days(self, days: Iterable[date], columns: Iterable[str] | None = None) -> Iterator[pd.DataFrame]:
        for day in days:
            yield self.read_day(day, columns)

    @cached_property
    def services(self) -> list[str]:
        column = pq.read_table(self.day_file(self.days[0]), columns=["service_name"]).column("service_name")
        return sorted(set(column.to_pylist()))


@dataclass(frozen=True)
class SplitPlan:
    """Spec 9.3. Day indexes are 0-based positions in the dataset."""

    train_days: tuple[int, ...] = (0, 1, 2, 3, 4, 5)
    val_days: tuple[int, ...] = (6,)
    test_days: tuple[int, ...] = (7, 8, 9)
    purge_minutes: int = 30
    unseen_services: int = 5
    seed: int = 42
    names: tuple[str, ...] = field(default=("train", "val", "test"), repr=False)

    def split_of_day(self, index: int) -> str:
        for name, days in zip(self.names, (self.train_days, self.val_days, self.test_days), strict=True):
            if index in days:
                return name
        raise ValueError(f"day {index} is in no split")

    def boundaries_ms(self, start_ms: int) -> list[int]:
        """Start of the first day of val and test: the split boundaries."""
        return [start_ms + min(self.val_days) * DAY_MS, start_ms + min(self.test_days) * DAY_MS]

    def choose_unseen(self, services: Iterable[str]) -> list[str]:
        ordered = sorted(services)
        rng = np.random.default_rng(self.seed)
        picked = rng.choice(len(ordered), size=self.unseen_services, replace=False)
        return sorted(ordered[i] for i in picked)

    def incident_split(self, incident: Incident, start_ms: int) -> str:
        index = max(0, (incident.onset_ms - start_ms) // DAY_MS)
        return self.split_of_day(int(index))

    def row_mask(
        self, frame: pd.DataFrame, split: str, start_ms: int, incident_splits: dict[str, str]
    ) -> npt.NDArray[np.bool_]:
        """Rows of `frame` that belong to `split`: right days, outside the purge gaps, and not part of an
        incident owned by an earlier split."""
        t = frame["t_ms"].to_numpy()
        day = (t - start_ms) // DAY_MS
        days = {"train": self.train_days, "val": self.val_days, "test": self.test_days}[split]
        mask = np.isin(day, days)
        purge = self.purge_minutes * 60_000
        for b in self.boundaries_ms(start_ms):
            mask &= ~((t >= b - purge) & (t < b))
        if "incident_id" in frame:
            owner = frame["incident_id"].map(incident_splits).fillna(split).to_numpy()
            mask &= owner == split
        return mask
