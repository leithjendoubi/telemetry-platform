"""Spec 9.8: training and serving images are built from the same dependency versions (joblib pickles)."""

from __future__ import annotations

from conftest import REPO, SERVICE_DIR

from detection_service.registry import CHECKED_LIBRARIES

SHARED = ("scikit-learn", "numpy", "scipy", "joblib", "pyarrow", "threadpoolctl")


def pins(path) -> dict[str, str]:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if "==" in line:
            name, version = line.split("==", 1)
            out[name.strip().lower().replace("_", "-")] = version.strip()
    return out


def test_serving_lock_pins_the_training_versions():
    serving = pins(SERVICE_DIR / "requirements.lock")
    training = pins(REPO / "ml" / "pipeline" / "requirements.lock")
    for name in SHARED:
        assert serving.get(name) == training.get(name), name


def test_every_checked_library_except_the_feature_library_is_pinned():
    serving = pins(SERVICE_DIR / "requirements.lock")
    for name in CHECKED_LIBRARIES:
        if name != "telemetry-features":  # installed from libs/telemetry-features in the same commit
            assert name in serving, name
