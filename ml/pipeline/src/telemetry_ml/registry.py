"""File-based model registry (spec 9.8, FR-MLP-05 fallback).

    ml/registry/telemetry-anomaly/<semver>/
        pipeline.joblib          calibrated sklearn estimator (StandardScaler + classifier, isotonic)
        baseline_table.parquet   per-service, hour-of-day baselines of the feature library
        manifest.json            name, version, status, featureSetVersion, ordered feature names, threshold,
                                 library versions, dataset manifest hash, commit, seeds, metrics, SHA-256 of
                                 every other file

The binary files stay out of Git (*.joblib, *.parquet); manifest.json is committed. The detection service
refuses an artefact whose hashes, feature-set version or library versions do not match (week 11).
"""

from __future__ import annotations

import hashlib
import json
from importlib.metadata import version
from pathlib import Path
from typing import Any

import joblib
import pyarrow as pa
import pyarrow.parquet as pq
from telemetry_features import features as tf

from .tracking import REPO, git_commit

REGISTRY = REPO / "ml" / "registry"
MODEL_NAME = "telemetry-anomaly"
PINNED = ("scikit-learn", "numpy", "scipy", "joblib", "telemetry-features")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def package(
    model: Any,
    baseline: tf.BaselineTable,
    *,
    semver: str,
    threshold: float,
    metadata: dict[str, Any],
    root: Path = REGISTRY,
) -> Path:
    out = root / MODEL_NAME / semver
    if (out / "manifest.json").exists():
        raise FileExistsError(f"{out} exists: registered versions are immutable, choose a new version")
    out.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, out / "pipeline.joblib", compress=3)
    pq.write_table(pa.table(baseline.to_columns()), out / "baseline_table.parquet")
    manifest = {
        "name": MODEL_NAME,
        "version": semver,
        "status": "STAGED",
        "featureSetVersion": tf.FEATURE_SET_VERSION,
        "featureNames": list(tf.FEATURE_NAMES),
        "threshold": threshold,
        "libraries": {lib: version(lib) for lib in PINNED},
        "commit": git_commit(),
        **metadata,
        "files": {name: sha256(out / name) for name in ("pipeline.joblib", "baseline_table.parquet")},
    }
    (out / "manifest.json").write_text(
        json.dumps(manifest, indent=2, default=str) + "\n", "utf-8", newline="\n"
    )
    return out
