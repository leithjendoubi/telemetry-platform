"""Small HTTP server for probes and Prometheus (spec 8.2: /health/live, /health/ready, /metrics).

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

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, generate_latest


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


def _handler(health: LoopHealth, registry: CollectorRegistry) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "detection-service"
        sys_version = ""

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

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            pass  # probes every few seconds would flood the logs

    return Handler


class HttpApi:
    def __init__(self, host: str, port: int, health: LoopHealth, registry: CollectorRegistry) -> None:
        self.server = ThreadingHTTPServer((host, port), _handler(health, registry))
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
