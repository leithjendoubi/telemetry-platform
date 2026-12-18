"""Model registry adapter: the ModelRepository of spec 7.3 (FR-DET-06, spec 9.8).

A registered model is a folder `<root>/<name>/<semver>/` with `manifest.json`, `pipeline.joblib` (one sklearn
Pipeline with a calibrated `predict_proba`) and `baseline_table.parquet` (the feature library's hour-of-day
baselines). `load_verified` refuses the folder, BEFORE anything is unpickled, when:
- the manifest's name or version is not the folder's, or the version is not a semantic version;
- the status is not VERIFIED or ACTIVE (STAGED only where explicitly allowed: dev and CI, until week 13);
- the feature-set version or the ordered feature names differ from the installed telemetry-features library;
- a file listed in the manifest is missing, is not a plain file name, or has another SHA-256;
- an installed library version differs from the one the model was trained with (joblib pickles are only safe
  to load with the same scikit-learn, NumPy, SciPy and joblib).
Only then is `pipeline.joblib` loaded: a hash check first means a swapped file is never unpickled.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

import joblib
import pyarrow.parquet as pq
from telemetry_features.episodes import SPEC_POLICY, EpisodePolicy
from telemetry_features.features import FEATURE_NAMES, FEATURE_SET_VERSION, BaselineTable

PIPELINE_FILE = "pipeline.joblib"
BASELINE_FILE = "baseline_table.parquet"
REQUIRED_FILES = (PIPELINE_FILE, BASELINE_FILE)
CHECKED_LIBRARIES = ("scikit-learn", "numpy", "scipy", "joblib", "telemetry-features")
SERVABLE = ("VERIFIED", "ACTIVE")

_SEMVER = re.compile(r"^\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?$")
_NAME = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
_FILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class ModelRefused(Exception):
    """The registry folder failed verification; the message says why. The service must not score with it."""


@dataclass(frozen=True)
class LoadedModel:
    name: str
    version: str
    status: str
    feature_set_version: str
    threshold: float
    episode_policy: EpisodePolicy  # spec 7.3, chosen with the threshold (manifest episodePolicy, week 13)
    libraries: dict[str, str]
    files: dict[str, str]
    loaded_at: str
    pipeline: Any  # sklearn Pipeline; only predict_proba is used
    baseline: BaselineTable

    def info(self) -> dict[str, Any]:
        """GET /v1/model (ModelInfo of openapi/detection-api.yaml)."""
        return {
            "name": self.name,
            "version": self.version,
            "status": self.status,
            "featureSetVersion": self.feature_set_version,
            "threshold": self.threshold,
            "episodePolicy": {
                "openK": self.episode_policy.open_k,
                "openN": self.episode_policy.open_n,
                "closeN": self.episode_policy.close_n,
            },
            "libraries": dict(self.libraries),
            "files": dict(self.files),
            "loadedAt": self.loaded_at,
        }


def episode_policy(value: object) -> EpisodePolicy:
    """The manifest's episodePolicy; models registered before week 13 have none and use spec 7.3's default."""
    if value is None:
        return SPEC_POLICY
    keys = ("openK", "openN", "closeN")
    if not isinstance(value, dict) or set(value) != set(keys):
        raise ModelRefused(f"episodePolicy {value!r} must have exactly {', '.join(keys)}")
    numbers = [value[k] for k in keys]
    if not all(isinstance(n, int) and not isinstance(n, bool) for n in numbers):
        raise ModelRefused(f"episodePolicy {value!r} must hold integers")
    try:
        return EpisodePolicy(*numbers)
    except ValueError as err:
        raise ModelRefused(str(err)) from None


def installed_versions(names: tuple[str, ...] = CHECKED_LIBRARIES) -> dict[str, str]:
    out: dict[str, str] = {}
    for name in names:
        try:
            out[name] = version(name)
        except PackageNotFoundError:
            out[name] = "not installed"
    return out


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def load_verified(
    root: Path,
    name: str,
    semver: str,
    *,
    allow_staged: bool,
    loaded_at: datetime,
    installed: Mapping[str, str] | None = None,
) -> LoadedModel:
    if not _NAME.match(name):
        raise ModelRefused(f"model name {name!r} is not a registry name")
    if not _SEMVER.match(semver):
        raise ModelRefused(f"model version {semver!r} is not a semantic version")
    folder = root / name / semver
    manifest_path = folder / "manifest.json"
    if not manifest_path.is_file():
        raise ModelRefused(f"no manifest at {manifest_path}")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except ValueError as err:
        raise ModelRefused(f"manifest is not JSON: {err}") from None

    if manifest.get("name") != name or manifest.get("version") != semver:
        raise ModelRefused(
            f"manifest names {manifest.get('name')}/{manifest.get('version')}, folder is {name}/{semver}"
        )
    status = manifest.get("status")
    allowed = (*SERVABLE, "STAGED") if allow_staged else SERVABLE
    if status not in allowed:
        raise ModelRefused(f"status {status!r} is not servable (allowed: {', '.join(allowed)})")
    if manifest.get("featureSetVersion") != FEATURE_SET_VERSION:
        raise ModelRefused(
            f"feature set {manifest.get('featureSetVersion')!r}, the service computes {FEATURE_SET_VERSION!r}"
        )
    if manifest.get("featureNames") != list(FEATURE_NAMES):
        raise ModelRefused("ordered feature names differ from the telemetry-features library")
    threshold = manifest.get("threshold")
    if not isinstance(threshold, int | float) or not 0.0 <= threshold <= 1.0:
        raise ModelRefused(f"threshold {threshold!r} is not a probability")
    policy = episode_policy(manifest.get("episodePolicy"))

    files = manifest.get("files")
    if not isinstance(files, dict):
        raise ModelRefused("manifest lists no files")
    for required in REQUIRED_FILES:
        if required not in files:
            raise ModelRefused(f"manifest does not list {required}")
    for file_name, expected in files.items():
        if not _FILE.match(str(file_name)):
            raise ModelRefused(f"file name {file_name!r} is not a plain file name")
        path = folder / file_name
        if not path.is_file():
            raise ModelRefused(f"{file_name} is missing")
        actual = sha256(path)
        if actual != expected:
            raise ModelRefused(f"{file_name}: SHA-256 {actual} differs from the manifest's {expected}")

    trained_with = manifest.get("libraries") or {}
    have = dict(installed) if installed is not None else installed_versions()
    for lib in CHECKED_LIBRARIES:
        if trained_with.get(lib) != have.get(lib):
            raise ModelRefused(
                f"{lib} {have.get(lib)} is installed, the model was trained with {trained_with.get(lib)}"
            )

    # verified: only now is anything unpickled
    pipeline = joblib.load(folder / PIPELINE_FILE)
    if not callable(getattr(pipeline, "predict_proba", None)):
        raise ModelRefused(f"{PIPELINE_FILE} has no predict_proba")
    n_in = getattr(pipeline, "n_features_in_", len(FEATURE_NAMES))
    if n_in != len(FEATURE_NAMES):
        raise ModelRefused(
            f"{PIPELINE_FILE} expects {n_in} features, feature set v1 has {len(FEATURE_NAMES)}"
        )
    baseline = BaselineTable.from_columns(pq.read_table(folder / BASELINE_FILE).to_pydict())

    return LoadedModel(
        name=name,
        version=semver,
        status=str(status),
        feature_set_version=FEATURE_SET_VERSION,
        threshold=float(threshold),
        episode_policy=policy,
        libraries={k: str(v) for k, v in trained_with.items()},
        files={str(k): str(v) for k, v in files.items()},
        loaded_at=loaded_at.strftime("%Y-%m-%dT%H:%M:%S.") + f"{loaded_at.microsecond // 1000:03d}Z",
        pipeline=pipeline,
        baseline=baseline,
    )
