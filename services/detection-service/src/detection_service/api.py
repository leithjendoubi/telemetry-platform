"""HTTP API of the detection service, FastAPI on uvicorn (spec 6.5, 8.2, FR-DET-05):
/health/live, /health/ready, /metrics, POST /v1/predict, GET /v1/model
(libs/telemetry-contracts/openapi/detection-api.yaml).

One uvicorn worker in a daemon thread next to the consume loop (spec 6.5: "one uvicorn worker per container;
inference on a bounded thread pool"). POST /v1/predict never scores on the event loop: it hands the body to
the one scoring thread of predict.py (the bounded pool, of size one), which micro-batches the requests waiting
at that moment, and awaits the answer. The endpoint's LAT-INF is measured here, from the request's arrival to
its answer, so waiting for the scorer is included. Answers follow the Spring services: {"status":"UP"} with
200, {"status":"DOWN"} with 503; errors are RFC 9457 problem details.

live  = the consume loop turned within `stale_after_s` (a stuck loop must be restarted).
ready = live, and the consumer has subscribed. The process only gets this far with a verified model
        (FR-DET-06: the model is loaded and checked before the loop and this server start).
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest
from starlette.exceptions import HTTPException

MAX_BODY = 256 * 1024  # same limit as the ingest API (FR-ING-08)

# body -> future of (status, JSON body); see predict.HttpPredictor.submit
PredictSubmit = Callable[[bytes], "Future[tuple[int, dict[str, Any]]]"]
# (status, seconds from request arrival to answer) -> metric
PredictObserver = Callable[[int, float], None]


class LoopHealth:
    """Written by the consume loop, read by the HTTP threads."""

    def __init__(self, stale_after_s: float = 30.0, clock: Callable[[], float] = time.monotonic) -> None:
        self.stale_after_s = stale_after_s
        self.clock = clock
        self._last_turn: float | None = None
        self.subscribed = False

    def turned(self) -> None:
        self._last_turn = self.clock()

    def live(self) -> bool:
        return self._last_turn is not None and self.clock() - self._last_turn < self.stale_after_s

    def ready(self) -> bool:
        return self.live() and self.subscribed


def _problem(status: int, title: str, detail: str | None = None) -> JSONResponse:
    body: dict[str, Any] = {"status": status, "title": title}
    if detail:
        body["detail"] = detail
    return JSONResponse(body, status_code=status, media_type="application/problem+json")


class _TooLarge(Exception):
    pass


async def _read_body(request: Request) -> bytes:
    """The request body, refused beyond MAX_BODY bytes without reading the rest (also when chunked)."""
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > MAX_BODY:
        raise _TooLarge
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise _TooLarge
    return bytes(body)


def create_app(
    health: LoopHealth,
    registry: CollectorRegistry,
    predict: PredictSubmit | None = None,
    model_info: Callable[[], dict[str, Any]] | None = None,
    observe: PredictObserver | None = None,
) -> FastAPI:
    app = FastAPI(title="detection-service", docs_url=None, redoc_url=None, openapi_url=None)

    @app.exception_handler(HTTPException)
    async def problem_details(_: Request, exc: HTTPException) -> JSONResponse:
        return _problem(exc.status_code, str(exc.detail))

    @app.get("/health/live")
    def live() -> JSONResponse:
        ok = health.live()
        return JSONResponse({"status": "UP" if ok else "DOWN"}, status_code=200 if ok else 503)

    @app.get("/health/ready")
    def ready() -> JSONResponse:
        ok = health.ready()
        return JSONResponse({"status": "UP" if ok else "DOWN"}, status_code=200 if ok else 503)

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/model")
    def model() -> JSONResponse:
        if model_info is None:
            return _problem(404, "Not Found")
        return JSONResponse(model_info())

    @app.post("/v1/predict")
    async def predict_endpoint(request: Request) -> Response:
        if predict is None:
            return _problem(404, "Not Found")
        started = time.perf_counter()
        try:
            body = await _read_body(request)
        except _TooLarge:
            response = _problem(413, "Payload Too Large", f"body larger than {MAX_BODY} bytes")
            response.headers["Connection"] = "close"  # the rest of the body was not read
            if observe is not None:
                observe(413, time.perf_counter() - started)
            return response
        status, answer = await asyncio.wrap_future(predict(body))
        kind = "application/json" if status == 200 else "application/problem+json"
        answered = Response(json.dumps(answer, separators=(",", ":")), status_code=status, media_type=kind)
        if observe is not None:
            observe(status, time.perf_counter() - started)
        return answered

    return app


class HttpApi:
    """uvicorn serving `app` in a daemon thread; port 0 picks a free port (tests)."""

    def __init__(self, host: str, port: int, app: FastAPI) -> None:
        config = uvicorn.Config(
            app, host=host, port=port, log_config=None, access_log=False, lifespan="off", workers=1
        )
        self.server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self.server.run, name="http", daemon=True)

    @property
    def port(self) -> int:
        sockets = self.server.servers[0].sockets
        return int(sockets[0].getsockname()[1])

    def start(self, timeout_s: float = 10.0) -> HttpApi:
        self._thread.start()
        deadline = time.monotonic() + timeout_s
        while not self.server.started:
            if not self._thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("HTTP server did not start")
            time.sleep(0.01)
        return self

    def stop(self) -> None:
        self.server.should_exit = True
        self._thread.join(10)
