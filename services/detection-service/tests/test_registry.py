"""FR-DET-06: models load only after SHA-256, feature-set and library verification (spec 9.8)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import REGISTERED, REGISTRY, build_registry
from telemetry_features.episodes import SPEC_POLICY, EpisodePolicy
from telemetry_features.features import FEATURE_NAMES

from detection_service.registry import ModelRefused, load_verified

NOW = datetime(2026, 12, 17, 12, 0, 0, 5000, tzinfo=UTC)


def load(root: Path, version: str = "9.9.9", allow_staged: bool = False, **kw):
    return load_verified(root, "telemetry-anomaly", version, allow_staged=allow_staged, loaded_at=NOW, **kw)


def edit_manifest(folder: Path, **changes) -> None:
    path = folder / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest.update(changes)
    path.write_text(json.dumps(manifest), encoding="utf-8")


def test_registered_release_candidate_loads():
    model = load_verified(REGISTRY, *REGISTERED, allow_staged=True, loaded_at=NOW)
    assert model.version == "1.0.0-rc.1" and model.feature_set_version == "v1"
    assert 0.0 < model.threshold < 1.0
    assert model.pipeline.n_features_in_ == len(FEATURE_NAMES)


def test_verified_model_loads_and_describes_itself(tmp_path):
    build_registry(tmp_path)
    info = load(tmp_path).info()
    assert info["status"] == "VERIFIED" and info["loadedAt"] == "2026-12-17T12:00:00.005Z"
    assert set(info["files"]) == {"pipeline.joblib", "baseline_table.parquet"}
    assert info["libraries"]["scikit-learn"]


def test_episode_policy_comes_from_the_manifest(tmp_path):
    """Week 13: the policy is chosen with the threshold and stored in the manifest; older models have none."""
    folder = build_registry(tmp_path)
    assert load(tmp_path).episode_policy == SPEC_POLICY
    edit_manifest(folder, episodePolicy={"openK": 10, "openN": 12, "closeN": 8})
    model = load(tmp_path)
    assert model.episode_policy == EpisodePolicy(10, 12, 8)
    assert model.info()["episodePolicy"] == {"openK": 10, "openN": 12, "closeN": 8}


def test_staged_model_needs_explicit_permission(tmp_path):
    build_registry(tmp_path, status="STAGED")
    with pytest.raises(ModelRefused, match="not servable"):
        load(tmp_path)
    assert load(tmp_path, allow_staged=True).status == "STAGED"


def test_swapped_pipeline_is_refused_before_it_is_unpickled(tmp_path, monkeypatch):
    folder = build_registry(tmp_path)
    (folder / "pipeline.joblib").write_bytes(b"not the trained model")
    unpickled = []
    monkeypatch.setattr("detection_service.registry.joblib.load", lambda *a: unpickled.append(a))
    with pytest.raises(ModelRefused, match=r"pipeline\.joblib: SHA-256"):
        load(tmp_path)
    assert unpickled == []


def test_changed_baseline_table_is_refused(tmp_path):
    folder = build_registry(tmp_path)
    with (folder / "baseline_table.parquet").open("ab") as f:
        f.write(b"\0")
    with pytest.raises(ModelRefused, match=r"baseline_table\.parquet: SHA-256"):
        load(tmp_path)


@pytest.mark.parametrize(
    "changes, reason",
    [
        ({"featureSetVersion": "v2"}, "feature set 'v2'"),
        ({"featureNames": list(reversed(FEATURE_NAMES))}, "ordered feature names"),
        ({"version": "9.9.8"}, "folder is"),
        ({"threshold": 1.5}, "not a probability"),
        ({"files": {"pipeline.joblib": "0" * 64}}, "does not list baseline_table.parquet"),
        ({"status": "RETIRED"}, "not servable"),
        ({"episodePolicy": {"openK": 6, "openN": 5, "closeN": 8}}, "invalid episode policy"),
        ({"episodePolicy": {"openK": 3, "openN": 5}}, "must have exactly"),
        ({"episodePolicy": {"openK": 3.5, "openN": 5, "closeN": 8}}, "must hold integers"),
    ],
)
def test_manifest_mismatches_are_refused(tmp_path, changes, reason):
    edit_manifest(build_registry(tmp_path), **changes)
    with pytest.raises(ModelRefused, match=reason):
        load(tmp_path)


def test_file_outside_the_folder_is_refused(tmp_path):
    folder = build_registry(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    edit_manifest(folder, files={**manifest["files"], "../secret": "0" * 64})
    with pytest.raises(ModelRefused, match="not a plain file name"):
        load(tmp_path)


def test_other_library_versions_are_refused(tmp_path):
    build_registry(tmp_path)
    from detection_service.registry import installed_versions

    other = dict(installed_versions(), **{"scikit-learn": "1.9.0"})
    with pytest.raises(ModelRefused, match=r"scikit-learn 1\.9\.0 is installed"):
        load(tmp_path, installed=other)


@pytest.mark.parametrize("version", ["../1.0.0", "latest", "1.0"])
def test_version_must_be_semantic(tmp_path, version):
    with pytest.raises(ModelRefused, match="not a semantic version"):
        load(tmp_path, version=version)


def test_missing_folder_is_refused(tmp_path):
    with pytest.raises(ModelRefused, match="no manifest"):
        load(tmp_path)


def test_service_does_not_start_with_a_refused_model(tmp_path, monkeypatch):
    """FR-DET-06: exit code 3 before any HTTP server or consumer exists."""
    import logging

    from detection_service import __main__ as entry

    build_registry(tmp_path, status="STAGED")
    monkeypatch.setenv("DETECTION_REGISTRY_DIR", str(tmp_path))
    monkeypatch.setenv("DETECTION_MODEL_VERSION", "9.9.9")
    monkeypatch.delenv("DETECTION_ALLOW_STAGED", raising=False)
    monkeypatch.setattr(entry, "DetectionService", lambda *a, **k: pytest.fail("must not start"))
    try:
        assert entry.main() == entry.EXIT_MODEL_REFUSED
    finally:
        logging.getLogger().handlers.clear()


def test_bm07_benchmark_runs_on_the_registered_model(capsys, monkeypatch):
    from detection_service import benchmark

    monkeypatch.setenv("DETECTION_ALLOW_STAGED", "true")
    monkeypatch.setenv("DETECTION_REGISTRY_DIR", str(REGISTRY))
    code = benchmark.main(["--batch", "8", "--repeats", "20", "--warmup", "2"])
    result = json.loads(capsys.readouterr().out)
    # the verdict depends on the machine (a busy CI runner may exceed 20 ms once in 20 calls): only its
    # consistency with the exit code is checked here; BM-07 itself runs in the image with --cpus 2
    assert code == (0 if result["passed"] else 1)
    assert result["passed"] == (result["lat_model_ms"]["p99"] <= result["target_p99_ms"])
    assert result["batch_rows"] == 8 and result["model"] == "telemetry-anomaly/1.0.0-rc.2"
    assert 0 < result["lat_model_ms"]["p50"] <= result["lat_model_ms"]["p99"]
    assert result["scorer_micro_batch_ms"]["p99"] >= result["lat_model_ms"]["p50"]
