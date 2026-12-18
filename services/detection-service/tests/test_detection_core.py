"""Window store, scorer and episodes: the detection core without Kafka (FR-DET-01, 02, 04, 09; spec 7.3)."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime

import numpy as np
import pytest
from conftest import CONTRACTS, REGISTERED, REGISTRY, START_MS, events_of, series
from jsonschema import Draft202012Validator, FormatChecker
from telemetry_features.features import KEY, featurise_series

from detection_service.episodes import EpisodeBook, episode_id
from detection_service.registry import load_verified
from detection_service.scorer import Scored, Scorer, explain
from detection_service.windows import MAX_GAP_MS, WARMUP_EVENTS, Placement, WindowStore

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def model():
    return load_verified(REGISTRY, *REGISTERED, allow_staged=True, loaded_at=NOW)


def sample(v: float = 1.0) -> dict[str, float]:
    from telemetry_features.features import RAW_METRICS

    return dict.fromkeys(RAW_METRICS, v)


# ------------------------------------------------------------------ window store
def test_first_twenty_samples_after_a_cold_start_are_warmup():
    store = WindowStore()
    flags = [store.place("i", START_MS + k * 15_000, sample()).warmup for k in range(25)]
    assert flags == [True] * WARMUP_EVENTS + [False] * 5
    assert store.cold_starts == 1


def test_window_keeps_at_most_sixty_samples():
    store = WindowStore()
    for k in range(70):
        placement = store.place("i", START_MS + k * 15_000, sample(k))
    values = placement.window[0]["cpu_usage_pct"][0]
    assert values.shape == (60,) and values[0] == 10 and values[-1] == 69


def test_late_and_duplicate_samples_are_scored_causally_but_not_stored():
    store = WindowStore()
    for k in range(30):
        store.place("i", START_MS + k * 15_000, sample(k))
    late = store.place("i", START_MS + 10 * 15_000 - 1, sample(99))
    assert not late.in_order and store.out_of_order == 1
    window = late.window[0]["cpu_usage_pct"][0]
    assert list(window[~np.isnan(window)]) == [*range(10), 99]  # only older samples, then itself
    assert late.warmup  # 10 samples before it
    duplicate = store.place("i", START_MS + 29 * 15_000, sample(5))
    assert not duplicate.in_order and store.out_of_order == 2
    nxt = store.place("i", START_MS + 30 * 15_000, sample(30)).window[0]["cpu_usage_pct"][0]
    assert list(nxt[-3:]) == [28, 29, 30]  # neither the late nor the duplicate sample was stored


def test_a_long_gap_starts_the_window_again():
    store = WindowStore()
    for k in range(30):
        store.place("i", START_MS + k * 15_000, sample())
    after = store.place("i", START_MS + 29 * 15_000 + MAX_GAP_MS + 1, sample())
    assert after.cold_start and after.warmup and store.cold_starts == 2
    assert int((~np.isnan(after.window[1][0])).sum()) == 1


def test_store_forgets_the_least_recently_seen_instance():
    store = WindowStore(max_instances=2)
    store.place("a", START_MS, sample())
    store.place("b", START_MS, sample())
    store.place("a", START_MS + 15_000, sample())
    store.place("c", START_MS, sample())
    assert len(store) == 2
    assert store.place("b", START_MS + 15_000, sample()).cold_start  # b was forgotten, a was kept
    assert not store.place("c", START_MS + 15_000, sample()).cold_start


# ------------------------------------------------------------------ scorer
def test_online_scores_equal_the_offline_training_path(model):
    """FR-MLP-02: the service's windows and the training featurisation give the same probabilities."""
    raw, times = series(150, spike_from=110)
    scored, _ = Scorer(model).score(events_of(raw, times))
    online = np.array([s.probability for s in scored])
    features = featurise_series(
        {k: np.asarray(v, dtype=np.float64) for k, v in raw.items()},
        np.asarray(times, dtype=np.float64),
        "checkout-api",
        model.baseline,
    ).astype(np.float32)
    offline = model.pipeline.predict_proba(features)[:, 1]
    np.testing.assert_allclose(online, offline, rtol=0, atol=1e-12)
    assert online[115:].mean() > 0.5 > online[30:100].mean(), "the spike must look anomalous to rc.1"


def test_micro_batch_gives_the_same_result_as_one_by_one(model):
    raw, times = series(80)
    events = events_of(raw, times)
    together, _ = Scorer(model).score(events)
    single = Scorer(model)
    apart = [single.score([e])[0][0] for e in events]
    assert [s.prediction for s in together] == [s.prediction for s in apart]


def test_one_predict_proba_call_per_micro_batch(model):
    calls = []
    scorer = Scorer(model)
    original = model.pipeline.predict_proba

    class Spy:
        def predict_proba(self, x):
            calls.append((x.shape, x.dtype))
            return original(x)

    scorer.model = type(model)(**{**model.__dict__, "pipeline": Spy()})
    raw, times = series(64)
    scorer.score(events_of(raw, times))
    assert calls == [((64, 62), np.float32)]  # float32 as in training (telemetry_ml.featurise)


def test_scored_record_matches_the_contract(model, scored_validator):
    raw, times = series(30)
    events = events_of(raw, times)
    scored, timings = Scorer(model).score(events)
    record = dict(events[-1], prediction=scored[-1].prediction, scoredAt="2026-12-17T12:00:00.000Z")
    assert [e.message for e in scored_validator.iter_errors(record)] == []
    assert record["prediction"]["modelVersion"] == "1.0.0-rc.1"
    assert [s.prediction["warmup"] for s in scored[:21]] == [True] * 20 + [False]
    assert min(timings.window_s, timings.features_s, timings.model_s) >= 0


def test_explanation_names_the_metric_that_moved():
    raw, times = series(40, spike_from=39)
    placement = WindowStore()
    for i, t in enumerate(times):
        last = placement.place("i", t, {k: float(v[i]) for k, v in raw.items()})
    rows = explain(last.window)
    assert len(rows) == 3 and {r["feature"] for r in rows} <= set(KEY)
    assert rows[0]["feature"] in ("p95_ms", "error_pct", "cpu") and rows[0]["zScore"] > 5
    assert all(np.isfinite(r["zScore"]) for r in rows)


# ------------------------------------------------------------------ episodes
@pytest.fixture(scope="module")
def episode_validator():
    schema = json.loads((CONTRACTS / "schemas" / "anomaly-episode.1.0.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def run_book(book: EpisodeBook, events, positives, *, warmup=None, in_order=None, history=None):
    window = WindowStore().place("x", START_MS, sample()).window
    out = []
    for i, (event, pos) in enumerate(zip(events, positives, strict=True)):
        placement = Placement(
            window,
            history=history[i] if history else 60,
            warmup=bool(warmup and warmup[i]),
            in_order=in_order[i] if in_order else True,
            cold_start=False,
        )
        prediction = {
            "probability": 0.9 if pos else 0.01,
            "isAnomaly": pos,
            "threshold": 0.05,
            "modelVersion": "1.0.0-rc.1",
            "featureSetVersion": "v1",
            "warmup": placement.warmup,
        }
        record = book.update(event, Scored(prediction, placement), "2026-12-17T12:00:00.000Z")
        if record is not None:
            out.append((i, record))
    return out


def test_episode_opens_on_three_of_five_and_closes_after_eight_negatives(episode_validator):
    raw, times = series(30)
    events = events_of(raw, times)
    positives = [False] * 5 + [True, False, True, True] + [False] * 8 + [False] * 13
    records = run_book(EpisodeBook(), events, positives)
    assert [(i, r["type"]) for i, r in records] == [(8, "OPENED"), (16, "CLOSED")]
    opened, closed = records[0][1], records[1][1]
    for _, r in records:
        assert [e.message for e in episode_validator.iter_errors(r)] == []
    assert opened["episodeId"] == closed["episodeId"] == episode_id("checkout-api-07", events[8]["eventId"])
    assert opened["closedAt"] is None and closed["closedAt"] == events[16]["timestamp"]
    assert closed["openedAt"] == events[8]["timestamp"] and closed["samples"] == 9


def test_replay_gives_the_same_episode_id():
    raw, times = series(12)
    events = events_of(raw, times)
    positives = [True] * 12
    first = run_book(EpisodeBook(), events, positives)[0][1]["episodeId"]
    assert run_book(EpisodeBook(), events, positives)[0][1]["episodeId"] == first


def test_warmup_and_out_of_order_predictions_never_open_an_episode():
    raw, times = series(10)
    events = events_of(raw, times)
    assert run_book(EpisodeBook(), events, [True] * 10, warmup=[True] * 10) == []
    assert run_book(EpisodeBook(), events, [True] * 10, in_order=[False] * 10) == []


def test_episodes_wait_for_a_full_window():
    """ADR-0019 point 9: predictions of an incomplete window (after warm-up, before 60 samples) count as
    negatives, because the model was trained on full windows; afterwards the policy works as usual."""
    raw, times = series(12)
    events = events_of(raw, times)
    partial = [30] * 12
    assert run_book(EpisodeBook(), events, [True] * 12, history=partial) == []
    full = [58, 58, 59, 59, 59] + [60] * 7
    assert run_book(EpisodeBook(), events, [True] * 12, history=full)[0][0] == 4  # 3 of 5 from the first full
    assert run_book(EpisodeBook(min_history=20), events, [True] * 12, history=partial)[0][0] == 2


def test_window_store_reports_the_history_of_each_sample():
    store = WindowStore()
    history = [store.place("i", START_MS + k * 15_000, sample()).history for k in range(65)]
    assert history[:3] == [0, 1, 2] and history[59] == 59 and history[60:] == [60] * 5


def test_new_peak_is_an_update():
    raw, times = series(6)
    events = events_of(raw, times)
    book = EpisodeBook()
    run_book(book, events[:3], [True] * 3)
    window = WindowStore().place("x", START_MS, sample()).window
    higher = {
        "probability": 0.99,
        "isAnomaly": True,
        "threshold": 0.05,
        "modelVersion": "m",
        "featureSetVersion": "v1",
        "warmup": False,
    }
    record = book.update(events[3], Scored(higher, Placement(window, 60, False, True, False)), "x")
    assert record is not None and record["type"] == "UPDATED" and record["peakProbability"] == 0.99
    assert book.open_count == 1


def test_service_windows_reproduce_the_golden_features():
    """ADR-0018 point 2 / FR-MLP-02: the committed golden rows of the feature library, computed here through
    the service's own WindowStore (one window per sample, as live)."""
    import importlib.util

    from conftest import REPO
    from telemetry_features.features import compute

    tests_dir = REPO / "libs" / "telemetry-features" / "tests"
    spec = importlib.util.spec_from_file_location("feature_tests", tests_dir / "test_features.py")
    assert spec is not None and spec.loader is not None
    feature_tests = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(feature_tests)
    golden = json.loads((tests_dir / "golden-features-v1.json").read_text(encoding="utf-8"))
    raw, times = feature_tests.series(70, seed=11)
    table = feature_tests.baseline()
    store = WindowStore()
    rows = []
    for i, t in enumerate(times):
        placement = store.place("checkout-api-01", int(t), {k: float(v[i]) for k, v in raw.items()})
        rows.append(compute(placement.window[0], placement.window[1], ["checkout-api"], table)[0])
    np.testing.assert_allclose(np.array(rows[::7]), np.array(golden["rows"]), rtol=1e-9, atol=1e-9)


class LibrdkafkaLikeConsumer:
    """consume(n, timeout) as librdkafka does it: returns when n records are there or the timeout has passed.
    Records become available at the given delays (seconds) after the first consume call."""

    def __init__(self, delays):
        self.delays = list(delays)
        self.start = None
        self.taken = 0

    def _available(self):
        elapsed = time.perf_counter() - self.start
        return sum(1 for d in self.delays if d <= elapsed) - self.taken

    def consume(self, num_messages=1, timeout=-1.0):
        if self.start is None:
            self.start = time.perf_counter()
        end = time.perf_counter() + max(timeout, 0)
        while self._available() < num_messages and time.perf_counter() < end:
            time.sleep(0.0005)
        n = min(num_messages, max(self._available(), 0))
        self.taken += n
        return [object()] * n


def test_micro_batch_waits_at_most_20_ms_for_more_records(model):
    """FR-DET-02: up to 64 records OR 20 ms. Three records there at once, one more 10 ms later, the rest
    after 400 ms: the batch is the first four, closed about 20 ms after the first."""
    from detection_service.config import Settings
    from detection_service.service import DetectionService

    service = DetectionService(Settings(bootstrap_servers="localhost:1"), model)
    try:
        service.consumer.close()
        service.consumer = LibrdkafkaLikeConsumer([0, 0, 0, 0.010] + [0.4] * 100)
        started = time.perf_counter()
        messages, consumed_at = service.consume_micro_batch()
        took = time.perf_counter() - started
    finally:
        service.producer.flush(0)
    assert len(messages) == 4
    assert took < 0.15, f"micro-batch held {took * 1000:.0f} ms"
    assert consumed_at[3][0] - consumed_at[0][0] >= 0.008, "t_cons of the late record is when it arrived"


def test_service_uses_the_episode_policy_of_its_model(model):
    """Week 13: the policy travels with the model (manifest episodePolicy), not a service default."""
    import dataclasses

    from telemetry_features.episodes import EpisodePolicy

    from detection_service.config import Settings
    from detection_service.service import DetectionService

    strict = dataclasses.replace(model, episode_policy=EpisodePolicy(10, 12, 8))
    service = DetectionService(Settings(bootstrap_servers="localhost:1"), strict)
    try:
        service.consumer.close()
        assert service.episodes.policy == EpisodePolicy(10, 12, 8)
    finally:
        service.producer.flush(0)
