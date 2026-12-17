"""Data validation and label QA of a dataset (spec 16.2 week 8; G2: "D1 generated and validated").

Per day file, a pandera schema checks types, ranges and the row-level rules; then dataset-level checks:
- row counts and the file hashes equal the manifest; event IDs unique over the whole dataset;
- per instance, timestamps strictly increase (no duplicate samples in the offline data);
- label prevalence inside the spec range 1.0-2.0 %;
- LABEL QA: every row's `label`, `label_excluded` and `incident_id` are recomputed from incidents.jsonl with
the rule of spec 9.2 and compared with the file. The simulator labels the nominal sampling time, the file
holds the time with sensor jitter (B5), so a disagreement within 1 s of a window boundary is counted
separately as "boundary jitter"; any other disagreement is an error; - benign confounders (scenario B1-B3) are
never labelled positive; every incident window that is not self-healing has positive rows.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any

import numpy as np
import pandas as pd
import pandera.pandas as pa

from .data import Dataset

GRACE_MS = 2 * 60_000
BUFFER_MS = 10 * 60_000
JITTER_MS = 1_000

_nonneg = pa.Check.ge(0)
SCHEMA = pa.DataFrameSchema(
    {
        "event_id": pa.Column(str, nullable=False),
        "instance_id": pa.Column(str, pa.Check.str_matches(r"^[a-z0-9-]+-[0-9]{2}$")),
        "service_name": pa.Column(str),
        "environment": pa.Column(str, pa.Check.isin(["prod", "staging", "dev"])),
        "interval_seconds": pa.Column("int16", pa.Check.eq(15)),
        "cpu_usage_pct": pa.Column(float, pa.Check.in_range(0, 100)),
        "mem_used_bytes": pa.Column(int, _nonneg),
        "mem_limit_bytes": pa.Column(int, pa.Check.gt(0)),
        "net_rx_bps": pa.Column(float, _nonneg),
        "net_tx_bps": pa.Column(float, _nonneg),
        "disk_read_bps": pa.Column(float, _nonneg),
        "disk_write_bps": pa.Column(float, _nonneg),
        "active_threads": pa.Column(int, _nonneg),
        "http_rps": pa.Column(float, _nonneg),
        "http_error_pct": pa.Column(float, pa.Check.in_range(0, 100)),
        "http_p95_ms": pa.Column(float, _nonneg),
        "gc_pause_ms_min": pa.Column(float, _nonneg),
        "label": pa.Column("int8", pa.Check.isin([0, 1])),
        "label_excluded": pa.Column(bool),
        "scenario": pa.Column(
            str, pa.Check.isin(["", "S1", "S2", "S3", "S4", "S5", "S6", "S7", "B1", "B2", "B3"])
        ),
        "incident_id": pa.Column(str),
    },
    checks=[
        pa.Check(lambda d: d["mem_used_bytes"] <= d["mem_limit_bytes"], name="memory used <= limit"),
        pa.Check(lambda d: ~((d["label"] == 1) & d["label_excluded"]), name="positive rows are not excluded"),
        pa.Check(
            lambda d: (d["label"] == 0) | d["scenario"].str.startswith("S"), name="positives carry S1-S7"
        ),
        pa.Check(
            lambda d: ~d["scenario"].str.startswith("B") | (d["label"] == 0), name="confounders are normal"
        ),
    ],
    strict=False,
    coerce=False,
)


@dataclass
class DayReport:
    day: str
    rows: int
    schema_errors: list[str] = field(default_factory=list)
    non_increasing_times: int = 0
    label_mismatch: int = 0
    excluded_mismatch: int = 0
    incident_mismatch: int = 0
    boundary_jitter: int = 0
    positives: int = 0


@dataclass
class ValidationReport:
    dataset: str
    content_sha256: str
    rows: int = 0
    rows_manifest: int = 0
    duplicate_event_ids: int = 0
    file_hash_errors: list[str] = field(default_factory=list)
    prevalence: float = 0.0
    incident_windows_without_positives: list[str] = field(default_factory=list)
    days: list[DayReport] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            self.rows == self.rows_manifest
            and self.duplicate_event_ids == 0
            and not self.file_hash_errors
            and 0.010 <= self.prevalence <= 0.020
            and not self.incident_windows_without_positives
            and all(
                not d.schema_errors
                and d.non_increasing_times == 0
                and d.label_mismatch == 0
                and d.excluded_mismatch == 0
                and d.incident_mismatch == 0
                for d in self.days
            )
        )

    def as_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["ok"] = self.ok
        return out


def expected_labels(
    frame: pd.DataFrame, dataset: Dataset
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """(label, excluded, incident_id, near_boundary) recomputed from the ground truth for `frame` (sorted by
    instance then time)."""
    n = len(frame)
    label = np.zeros(n, dtype=np.int8)
    excluded = np.zeros(n, dtype=bool)
    incident = np.full(n, "", dtype=object)
    near = np.zeros(n, dtype=bool)
    ids = frame["instance_id"].to_numpy()
    t = frame["t_ms"].to_numpy()
    starts = np.flatnonzero(np.r_[True, ids[1:] != ids[:-1]])
    bounds = {str(ids[s]): (s, e) for s, e in zip(starts, np.r_[starts[1:], n], strict=True)}
    lo_t, hi_t = (int(t.min()), int(t.max())) if n else (0, 0)
    for inc in dataset.incidents:
        for w in inc.windows:
            end = w.recovery_ms + BUFFER_MS
            if w.instance_id not in bounds or w.onset_ms > hi_t + JITTER_MS or end < lo_t - JITTER_MS:
                continue
            s, e = bounds[w.instance_id]
            tt = t[s:e]
            inside = (tt >= w.onset_ms) & (tt <= end)
            positive = (tt >= w.onset_ms + GRACE_MS) & (tt <= w.recovery_ms)
            label[s:e][positive] = 1
            excluded[s:e][inside & ~positive] = True
            incident[s:e][inside] = w.incident_id
            for b in (w.onset_ms, w.onset_ms + GRACE_MS, w.recovery_ms, end):
                near[s:e] |= np.abs(tt - b) <= JITTER_MS
    return label, excluded, incident, near


def validate(dataset: Dataset, log: Any = print) -> ValidationReport:
    m = dataset.manifest
    report = ValidationReport(
        m["dataset"]["name"], m["datasetContentSha256"], rows_manifest=m["totals"]["rows"]
    )
    hashes = []
    positives_by_window: dict[str, int] = defaultdict(int)
    for f in m["files"]:
        digest = hashlib.sha256((dataset.root / f["path"]).read_bytes()).hexdigest()
        if digest != f["sha256"]:
            report.file_hash_errors.append(f["path"])
    for day in dataset.days:
        frame = dataset.read_day(day)
        rep = DayReport(day.isoformat(), len(frame))
        try:
            SCHEMA.validate(frame, lazy=True)
        except pa.errors.SchemaErrors as err:
            rep.schema_errors = sorted({f"{r.column}: {r.check}" for r in err.failure_cases.itertuples()})[
                :20
            ]
        ids = frame["instance_id"].to_numpy()
        t = frame["t_ms"].to_numpy()
        same = ids[1:] == ids[:-1]
        rep.non_increasing_times = int(np.sum(same & (t[1:] <= t[:-1])))
        label, excluded, incident, near = expected_labels(frame, dataset)
        got_label = frame["label"].to_numpy()
        got_excl = frame["label_excluded"].to_numpy()
        got_inc = frame["incident_id"].to_numpy()
        diff_label = got_label != label
        diff_excl = got_excl != excluded
        diff_inc = got_inc != incident
        rep.boundary_jitter = int(np.sum((diff_label | diff_excl | diff_inc) & near))
        rep.label_mismatch = int(np.sum(diff_label & ~near))
        rep.excluded_mismatch = int(np.sum(diff_excl & ~near))
        rep.incident_mismatch = int(np.sum(diff_inc & ~near))
        rep.positives = int(got_label.sum())
        for inc_id, n in pd.Series(got_inc[got_label == 1]).value_counts().items():
            positives_by_window[str(inc_id)] += int(n)
        hashes.append(pd.util.hash_pandas_object(frame["event_id"], index=False).to_numpy(dtype=np.uint64))
        report.rows += rep.rows
        report.days.append(rep)
        log(
            f"{day}: {rep.rows:,} rows, schema errors {len(rep.schema_errors)}, label mismatches "
            f"{rep.label_mismatch}/{rep.excluded_mismatch}/{rep.incident_mismatch}, "
            f"jitter {rep.boundary_jitter}"
        )
    all_ids = np.concatenate(hashes) if hashes else np.array([], dtype=np.uint64)
    report.duplicate_event_ids = int(len(all_ids) - len(np.unique(all_ids)))
    report.prevalence = sum(d.positives for d in report.days) / report.rows if report.rows else 0.0
    first, last = dataset.start_ms, dataset.start_ms + len(dataset.days) * 86_400_000
    for inc in dataset.incidents:
        inside = all(first <= w.onset_ms + GRACE_MS and w.recovery_ms < last for w in inc.windows)
        if not inc.self_healing and inside and positives_by_window.get(inc.incident_id, 0) == 0:
            report.incident_windows_without_positives.append(inc.incident_id)
    return report
