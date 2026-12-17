"""POST /v1/predict (FR-DET-05): the contract check of scoring.py around the consumer's Scorer.

The endpoint has its own WindowStore, so requests never change the consumer's windows or episodes; a sequence
of requests for one instance builds the same context the consumer would.

Requests are micro-batched like the consumer's records (FR-DET-02). The API's event loop hands each request
body to ONE scoring thread (`submit`) and awaits the answer; that thread takes every request already waiting,
parses and validates each, and scores the valid ones together with one predict_proba call (up to 64 events; a
larger single request alone). It never waits for more: under light load a request is scored alone at once,
under heavy load the batches grow. Waiting requests keep their arrival order, so two requests for one instance
are placed in its window in the order they came.

Week-11 BM-08 rehearsal, why it is built this way: one request at a time under a lock paid the fixed cost of
a predict_proba call (about 9 ms) for one row and saturated at 108 requests/s against the 250 of BM-08; with
32 request threads validating in parallel, the hand-offs between threads under the GIL gave p99 368 ms. Two
hand-offs per request (event loop -> scorer -> event loop) is the least Python allows next to the consumer.
"""

from __future__ import annotations

import queue
import threading
from collections.abc import Callable
from concurrent.futures import Future
from datetime import datetime
from typing import Any

from jsonschema import Draft202012Validator

from .metrics import DetectionMetrics
from .registry import LoadedModel
from .scorer import Scorer
from .scoring import check_predict, predict_answer
from .windows import WindowStore

MAX_BATCH_EVENTS = 64  # as the consumer (FR-DET-02); one request of up to 100 events is scored alone

Answer = tuple[int, dict[str, Any]]
_Waiting = tuple[bytes, "Future[Answer]"]
_Checked = tuple[list[dict[str, Any]], "Future[Answer]"]


class HttpPredictor:
    def __init__(
        self,
        model: LoadedModel,
        validator: Draft202012Validator,
        metrics: DetectionMetrics,
        clock: Callable[[], datetime],
        max_instances: int = 10_000,
    ) -> None:
        self.scorer = Scorer(model, WindowStore(max_instances))
        self.validator = validator
        self.metrics = metrics
        self.clock = clock
        self.batches = 0  # predict_proba calls made for the endpoint (tests, diagnostics)
        self._queue: queue.SimpleQueue[_Waiting] = queue.SimpleQueue()
        self._carry: _Checked | None = None
        self._thread = threading.Thread(target=self._score_forever, name="predict-scorer", daemon=True)
        self._thread.start()

    def submit(self, body: bytes) -> Future[Answer]:
        """Queue one request body; the future gets its (HTTP status, JSON body)."""
        done: Future[Answer] = Future()
        self._queue.put((body, done))
        return done

    def __call__(self, body: bytes) -> Answer:
        """Blocking form of submit (tests, tools)."""
        return self.submit(body).result()

    def observe(self, status: int, seconds: float) -> None:
        """LAT-INF of the endpoint (spec 4.3): request to response inside the service, measured by the API
        from the moment the request reached it, so waiting for the scorer is included."""
        self.metrics.predict_timer(status).observe(seconds)

    def _check(self, item: _Waiting) -> _Checked | None:
        """Parse and validate one request; a bad one is answered at once (None)."""
        body, done = item
        checked = check_predict(body, self.validator)
        if isinstance(checked, tuple):
            done.set_result(checked)
            return None
        return checked, done

    def _next_batch(self) -> list[_Checked]:
        """The oldest waiting valid request (blocking), then every other one already waiting, up to 64
        events."""
        batch: list[_Checked] = []
        if self._carry is not None:
            batch, self._carry = [self._carry], None
        while not batch:
            first = self._check(self._queue.get())
            if first is not None:
                batch.append(first)
        size = len(batch[0][0])
        while size < MAX_BATCH_EVENTS:
            try:
                item = self._check(self._queue.get_nowait())
            except queue.Empty:
                break
            if item is None:
                continue
            if size + len(item[0]) > MAX_BATCH_EVENTS:
                self._carry = item  # first in the next batch: arrival order is kept
                break
            batch.append(item)
            size += len(item[0])
        return batch

    def _score_forever(self) -> None:
        while True:
            batch = self._next_batch()
            events = [e for request, _ in batch for e in request]
            try:
                scored, _ = self.scorer.score(events)
            except Exception as err:  # noqa: BLE001 - handed to the waiting requests (500 by the API)
                for _, done in batch:
                    done.set_exception(err)
                continue
            self.batches += 1
            start = 0
            for request, done in batch:
                predictions = [s.prediction for s in scored[start : start + len(request)]]
                done.set_result(predict_answer(request, predictions, self.clock))
                start += len(request)
