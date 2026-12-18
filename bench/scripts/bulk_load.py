"""Bulk loader (FR-ANA-05): loads a simulator dataset (e.g. D1) into telemetry_event with PostgreSQL COPY.

    simulator\\.venv\\Scripts\\python bench\\scripts\\bulk_load.py <dataset directory>

What it does, and why:

1. Reads the dataset's manifest.json and checks the SHA-256 of every file: the data loaded is exactly the
   data that was generated (reproducibility, spec 9.1).
2. Refuses a dataset older than the raw retention policy (spec 8.4: 90 days): the policy would delete it.
   Generate datasets for loading with a recent `--start` (fleet_sim generate --start YYYY-MM-DD).
3. Per day file: COPY into a temporary staging table, then INSERT ... ON CONFLICT DO NOTHING into the
   hypertable, in one transaction. Loading twice gives the same rows (the second run inserts nothing).
4. Checks that every row of the manifest is in the table and prints a JSON report (rows/s for BM-11).

The rows were never scored, so anomaly_prob = 0, is_anomaly = false and model_version = 'bulk-unscored';
received_at = scored_at = event_time. Ground-truth columns stay in the dataset files (they are not part of
the spec 8.4 table). Connects as the analytics role, the owner of analytics_db (database per service).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa  # type: ignore[import-untyped]  # pyarrow ships no type information
import pyarrow.csv as pacsv  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

MODEL_VERSION = "bulk-unscored"
BATCH_ROWS = 200_000
# dataset column -> telemetry_event column (spec 8.4); the order is the staging table's column order
COLUMNS = (
    ("event_time", "event_time", "timestamptz"),
    ("event_id", "event_id", "uuid"),
    ("instance_id", "instance_id", "text"),
    ("service_name", "service_name", "text"),
    ("environment", "environment", "text"),
    ("region", "region", "text"),
    ("cpu_usage_pct", "cpu_usage_pct", "real"),
    ("mem_used_bytes", "mem_used_bytes", "bigint"),
    ("mem_limit_bytes", "mem_limit_bytes", "bigint"),
    ("net_rx_bps", "net_rx_bps", "real"),
    ("net_tx_bps", "net_tx_bps", "real"),
    ("disk_read_bps", "disk_read_bps", "real"),
    ("disk_write_bps", "disk_write_bps", "real"),
    ("active_threads", "active_threads", "integer"),
    ("http_rps", "http_rps", "real"),
    ("http_error_pct", "http_error_pct", "real"),
    ("http_p95_ms", "http_p95_ms", "real"),
    ("gc_pause_ms_min", "gc_pause_ms_min", "real"),
)
SOURCE = [c[0] for c in COLUMNS]
# Constant SQL text (no string building at run time). _check_statements() keeps it in line with COLUMNS.
CREATE_STAGING = (
    "CREATE TEMP TABLE staging (event_time timestamptz, event_id uuid, instance_id text, service_name text, "
    "environment text, region text, cpu_usage_pct real, mem_used_bytes bigint, mem_limit_bytes bigint, "
    "net_rx_bps real, net_tx_bps real, disk_read_bps real, disk_write_bps real, active_threads integer, "
    "http_rps real, http_error_pct real, http_p95_ms real, gc_pause_ms_min real) ON COMMIT DROP"
)
INSERT_FROM_STAGING = """
INSERT INTO telemetry_event (event_time, event_id, instance_id, service_name, environment, region,
    cpu_usage_pct, mem_used_bytes, mem_limit_bytes, net_rx_bps, net_tx_bps, disk_read_bps, disk_write_bps,
    active_threads, http_rps, http_error_pct, http_p95_ms, gc_pause_ms_min,
    received_at, scored_at, anomaly_prob, is_anomaly, is_warmup, model_version)
SELECT event_time, event_id, instance_id, service_name, environment, region,
    cpu_usage_pct, mem_used_bytes, mem_limit_bytes, net_rx_bps, net_tx_bps, disk_read_bps, disk_write_bps,
    active_threads, http_rps, http_error_pct, http_p95_ms, gc_pause_ms_min,
    event_time, event_time, 0, false, false, %s
FROM staging ON CONFLICT DO NOTHING
"""


def _check_statements() -> None:
    staging = ", ".join(f"{name} {kind}" for name, _, kind in COLUMNS)
    if f"({staging})" not in CREATE_STAGING:
        raise AssertionError("CREATE_STAGING does not match COLUMNS")
    target = ", ".join(c[1] for c in COLUMNS)
    if " ".join(INSERT_FROM_STAGING.split()).count(target) != 2:
        raise AssertionError("INSERT_FROM_STAGING does not match COLUMNS")


_check_statements()


class LoadError(RuntimeError):
    pass


@dataclass
class FileResult:
    path: str
    rows: int
    inserted: int
    seconds: float


@dataclass
class LoadReport:
    dataset: str
    content_sha256: str
    rows: int
    inserted: int
    already_present: int
    rows_in_table: int
    seconds: float
    rows_per_second: float
    files: list[FileResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.rows_in_table == self.rows and self.inserted + self.already_present == self.rows


# B1: the naive query baseline of spec 13.3 (week 14)
TARGETS = {"optimised": "analytics_db", "b1": "analytics_b1_db"}


def default_dsn(target: str = "optimised") -> str:
    env = os.environ
    return (
        f"host={env.get('POSTGRES_HOST', 'localhost')} port={env.get('POSTGRES_PORT', '5432')} "
        f"dbname={TARGETS[target]} user={env.get('ANALYTICS_DB_USER', 'analytics')} "
        f"password={env.get('ANALYTICS_DB_PASSWORD', 'analytics_dev_only')}"  # local dev value (.env.example)
    )


def read_manifest(dataset: Path, verify: bool = True, days: int | None = None) -> dict:
    """The manifest; with verify, the SHA-256 of the day files to load (the first `days`, default all)."""
    manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    if verify:
        for f in manifest["files"][:days]:
            digest = hashlib.sha256((dataset / f["path"]).read_bytes()).hexdigest()
            if digest != f["sha256"]:
                raise LoadError(f"{f['path']}: SHA-256 differs from the manifest (file changed or damaged)")
    return manifest


def check_retention(conn: psycopg.Connection, manifest: dict, today: date | None = None) -> None:
    row = conn.execute(
        "SELECT (config->>'drop_after')::interval FROM timescaledb_information.jobs "
        "WHERE proc_name = 'policy_retention' AND hypertable_name = 'telemetry_event'"
    ).fetchone()
    if row is None:
        return
    keep: timedelta = row[0]
    start = date.fromisoformat(manifest["dataset"]["start"])
    oldest_allowed = (today or datetime.now(UTC).date()) - keep + timedelta(days=1)  # one day of margin
    if start < oldest_allowed:
        raise LoadError(
            f"the dataset starts {start}, but the retention policy deletes rows older than {keep.days} days: "
            f"generate it with --start {oldest_allowed} or later"
        )


def batches(path: Path):
    """Record batches of the source columns, from Parquet or gzipped CSV."""
    if path.suffix == ".parquet":
        yield from pq.ParquetFile(path).iter_batches(batch_size=BATCH_ROWS, columns=SOURCE)
        return
    convert = pacsv.ConvertOptions(include_columns=SOURCE, column_types={"event_time": pa.string()})
    reader = pacsv.open_csv(
        path, read_options=pacsv.ReadOptions(block_size=32 << 20), convert_options=convert
    )
    yield from reader


def load_file(conn: psycopg.Connection, path: Path, model_version: str) -> tuple[int, int]:
    """(rows in the file, rows inserted). One transaction per file."""
    rows = 0
    with conn.transaction():
        conn.execute(CREATE_STAGING)
        with conn.cursor().copy("COPY staging FROM STDIN WITH (FORMAT csv)") as copy:
            for batch in batches(path):
                buffer = io.BytesIO()
                pacsv.write_csv(
                    pa.Table.from_batches([batch]), buffer, pacsv.WriteOptions(include_header=False)
                )
                copy.write(buffer.getvalue())
                rows += batch.num_rows
        inserted = conn.execute(INSERT_FROM_STAGING, (model_version,)).rowcount
    return rows, inserted


AGGREGATES = ("cagg_service_1m", "cagg_instance_1m", "cagg_service_5m", "cagg_service_1h")  # parents first


def refresh_aggregates(conn: psycopg.Connection, start: date, end: date) -> bool:
    """Backfill: the refresh policies only look back hours or days, so older loaded rows would never reach the
    continuous aggregates (they stay as pending invalidations). Refresh the loaded range, parents first.
    False (nothing done) for a database without aggregates: the B1 database of the naive query baseline."""
    row = conn.execute("SELECT count(*) FROM timescaledb_information.continuous_aggregates").fetchone()
    if not row or row[0] == 0:
        return False
    for view in AGGREGATES:
        conn.execute(
            "CALL refresh_continuous_aggregate(%s, %s::timestamptz, %s::timestamptz)",
            (view, start.isoformat(), end.isoformat()),
        )
    return True


def load(
    dataset: Path, dsn: str, model_version: str = MODEL_VERSION, log=print, days: int | None = None
) -> LoadReport:
    """Load the dataset, or only its first `days` day files (a partial load for a machine short of disk)."""
    manifest = read_manifest(dataset, days=days)
    start = date.fromisoformat(manifest["dataset"]["start"])
    days = min(days or manifest["dataset"]["days"], manifest["dataset"]["days"])
    end = start + timedelta(days=days)
    files: list[FileResult] = []
    began = time.perf_counter()
    with psycopg.connect(dsn, autocommit=True) as conn:
        check_retention(conn, manifest)
        for f in manifest["files"][:days]:
            t0 = time.perf_counter()
            rows, inserted = load_file(conn, dataset / f["path"], model_version)
            if rows != f["rows"]:
                raise LoadError(f"{f['path']}: read {rows} rows, the manifest says {f['rows']}")
            files.append(FileResult(f["path"], rows, inserted, round(time.perf_counter() - t0, 3)))
            log(f"{f['path']}: {rows:,} rows, {inserted:,} inserted in {files[-1].seconds:.1f} s")
        present = conn.execute(
            "SELECT count(*) FROM telemetry_event WHERE event_time >= %s AND event_time < %s "
            "AND model_version = %s",
            (start, end, model_version),
        ).fetchone()
        t0 = time.perf_counter()
        if refresh_aggregates(conn, start, end):
            log(f"continuous aggregates refreshed for {start} .. {end} in {time.perf_counter() - t0:.1f} s")
        else:
            log("no continuous aggregates in this database (B1): nothing to refresh")
    seconds = time.perf_counter() - began
    total = sum(f.rows for f in files)
    inserted = sum(f.inserted for f in files)
    return LoadReport(
        dataset=manifest["dataset"]["name"],
        content_sha256=manifest["datasetContentSha256"],
        rows=total,
        inserted=inserted,
        already_present=total - inserted,
        rows_in_table=int(present[0]) if present else 0,
        seconds=round(seconds, 3),
        rows_per_second=round(total / seconds, 1) if seconds else 0.0,
        files=files,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("dataset", type=Path, help="directory with manifest.json (fleet_sim generate --out)")
    parser.add_argument(
        "--target",
        choices=sorted(TARGETS),
        default="optimised",
        help="analytics_db (optimised, default) or analytics_b1_db (b1, the naive query baseline)",
    )
    parser.add_argument("--dsn", help="libpq connection string (default: from env and --target)")
    parser.add_argument("--model-version", default=MODEL_VERSION)
    parser.add_argument("--days", type=int, help="load only the first N day files (default: all)")
    args = parser.parse_args(argv)
    try:
        say = lambda m: print(m, file=sys.stderr)  # noqa: E731 - progress goes to stderr, the report to stdout
        dsn = args.dsn or default_dsn(args.target)
        report = load(args.dataset, dsn, args.model_version, log=say, days=args.days)
    except (LoadError, OSError, psycopg.Error) as err:
        print(f"error: {err}", file=sys.stderr)
        return 2
    print(json.dumps(asdict(report), indent=2))
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
