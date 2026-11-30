"""Entry point: `python -m detection_service`. Ctrl+C or SIGTERM stops it after the current batch."""

from __future__ import annotations

import logging
import signal
import sys
import threading

from . import logs, tracing
from .config import Settings
from .http_api import HttpApi
from .service import DeliveryFailed, DetectionStub


def main() -> int:
    logs.configure()
    provider = tracing.configure()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    settings = Settings.from_env()
    stub = DetectionStub(settings)
    api = None
    if settings.http_port:
        api = HttpApi(
            settings.http_host, settings.http_port, stub.health, stub.metrics.registry, stub.predict_http
        ).start()
        logging.getLogger("detection_service").info("HTTP on port %d", api.port)
    try:
        stub.run(stop)
    except DeliveryFailed as err:
        logging.getLogger("detection_service").error("stopping without commit: %s", err)
        return 1
    finally:
        if api is not None:
            api.stop()
        provider.shutdown()  # sends the spans still in the buffer
    return 0


if __name__ == "__main__":
    sys.exit(main())
