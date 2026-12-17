"""File-based experiment tracking (FR-MLP-05 fallback, spec 9.5 and 9.9; ADR-0017).

Every run appends one JSON line to ml/tracking/runs.jsonl: run ID, command, time, Git commit (and whether the
tree was dirty), dataset manifest hash, seeds, parameters, metrics and the library versions. Every scoring of
the TEST split is ALSO appended to ml/tracking/test-scorings.jsonl, because spec 9.3 allows at most 3 scorings
of release candidates and asks that each one is logged and disclosed.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import uuid
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[4]
TRACKING = REPO / "ml" / "tracking"


def tracking_root() -> Path:
    """ml/tracking, or $TELEMETRY_ML_TRACKING (tests write their runs elsewhere)."""
    return Path(os.environ.get("TELEMETRY_ML_TRACKING", TRACKING))


LIBRARIES = ("numpy", "pandas", "scikit-learn", "scipy", "joblib", "optuna", "pyarrow", "telemetry-features")


def git_commit() -> dict[str, Any]:
    def run(*args: str) -> str:
        cmd = ["git", *args]
        return subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, check=False).stdout.strip()  # noqa: S603

    return {
        "commit": run("rev-parse", "HEAD"),
        "dirty": bool(run("status", "--porcelain", "--untracked-files=no")),
    }


def environment() -> dict[str, str]:
    env = {"python": platform.python_version(), "platform": platform.platform()}
    for lib in LIBRARIES:
        try:
            env[lib] = version(lib)
        except PackageNotFoundError:
            env[lib] = "absent"
    return env


def log_run(
    kind: str, record: dict[str, Any], *, test_scoring: bool = False, root: Path | None = None
) -> str:
    root = root or tracking_root()
    run_id = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{kind}-{uuid.uuid4().hex[:6]}"
    line = {
        "run_id": run_id,
        "kind": kind,
        "time": datetime.now(UTC).isoformat(timespec="seconds"),
        "git": git_commit(),
        "environment": environment(),
        **record,
    }
    root.mkdir(parents=True, exist_ok=True)
    with open(root / "runs.jsonl", "a", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps(line, separators=(",", ":"), default=str) + "\n")
    if test_scoring:
        with open(root / "test-scorings.jsonl", "a", encoding="utf-8", newline="\n") as fh:
            fh.write(
                json.dumps(
                    {"run_id": run_id, "time": line["time"], "git": line["git"], "what": record.get("what")},
                    default=str,
                )
                + "\n"
            )
    return run_id


def test_scorings(root: Path | None = None) -> int:
    path = (root or tracking_root()) / "test-scorings.jsonl"
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines() if line.strip())
