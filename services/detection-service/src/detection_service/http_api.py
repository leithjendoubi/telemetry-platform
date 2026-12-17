"""Small HTTP server: probes, Prometheus and synchronous scoring (spec 8.2: /health/live, /health/ready,
/metrics, POST /v1/predict of libs/telemetry-contracts/openapi/detection-api.yaml).

Standard library only (ThreadingHTTPServer in a daemon thread), so the consume loop stays a plain loop.
Answers follow the Spring services: {"status":"UP"} with 200, {"status":"DOWN"} with 503.

live  = the consume loop turned within `stale_after_s` (a stuck loop must be restarted).
ready = live, and the consumer has subscribed (it can do work).
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BufferedIOBase
from typing import Any

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest

MAX_BODY = 256 * 1024  # same limit as the ingest API (FR-ING-08)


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


# body -> (status, JSON body); see scoring.handle_predict
PredictHandler = Callable[[bytes], tuple[int, dict[str, Any]]]


def _handler(
    health: LoopHealth, registry: CollectorRegistry, predict: PredictHandler | None
) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "detection-service"
        sys_version = ""
        # keep-alive: callers such as baseline B0 reuse connections (HTTP/1.0 closed each one, and a client
        # reusing a just-closed connection failed with "no bytes", week 7). Every answer has a Content-Length.
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/metrics":
                self._send(200, generate_latest(registry), CONTENT_TYPE_LATEST)
            elif path in ("/health/live", "/health/ready"):
                ok = health.live() if path.endswith("live") else health.ready()
                body = json.dumps({"status": "UP" if ok else "DOWN"}).encode()
                self._send(200 if ok else 503, body, "application/json")
            else:
                self._send(404, b'{"status":404,"title":"Not Found"}', "application/problem+json")

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] != "/v1/predict" or predict is None:
                self.close_connection = True  # the body was not read: this connection cannot be reused
                self._send(404, b'{"status":404,"title":"Not Found"}', "application/problem+json")
                return
            too_large = (
                413,
                {"status": 413, "title": "Payload Too Large", "detail": f"over {MAX_BODY} bytes"},
            )
            if "chunked" in (self.headers.get("Transfer-Encoding") or "").lower():
                body = _read_chunked(self.rfile, MAX_BODY)  # e.g. Java's HttpClient streams the body
                if body is None:
                    self.close_connection = True
                    status, answer = too_large
                else:
                    status, answer = predict(body)
            else:
                length = int(self.headers.get("Content-Length") or 0)
                if length > MAX_BODY:
                    self.close_connection = True  # do not read a body that will be refused
                    status, answer = too_large
                else:
                    status, answer = predict(self.rfile.read(length))
            kind = "application/json" if status == 200 else "application/problem+json"
            self._send(status, json.dumps(answer, separators=(",", ":")).encode(), kind)

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass  # probes every few seconds would flood the logs

    return Handler


def _read_chunked(stream: BufferedIOBase, limit: int) -> bytes | None:
    """A Transfer-Encoding: chunked body (RFC 9112 section 7.1), or None when it exceeds `limit` bytes."""
    body = bytearray()
    while True:
        size_line = stream.readline(1024)
        size = int(size_line.split(b";", 1)[0].strip() or b"0", 16)
        if size == 0:
            while stream.readline(1024) not in (b"\r\n", b"\n", b""):
                pass  # trailer fields
            return bytes(body)
        if len(body) + size > limit:
            return None
        body += stream.read(size)
        stream.readline(1024)  # CRLF after the chunk


class HttpApi:
    def __init__(
        self,
        host: str,
        port: int,
        health: LoopHealth,
        registry: CollectorRegistry,
        predict: PredictHandler | None = None,
    ) -> None:
        self.server = ThreadingHTTPServer((host, port), _handler(health, registry, predict))
        self.server.daemon_threads = True
        self._thread = threading.Thread(target=self.server.serve_forever, name="http", daemon=True)

    @property
    def port(self) -> int:
        return int(self.server.server_address[1])

    def start(self) -> HttpApi:
        self._thread.start()
        return self

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
