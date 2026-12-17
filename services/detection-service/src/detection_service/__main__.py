"""Entry point: `python -m detection_service`. Ctrl+C or SIGTERM stops it after the current micro-batch.

Start-up order (FR-DET-06): load and verify the model, then start the HTTP server and the consume loop.
A model that fails verification stops the process with exit code 3 and the reason in the log: the service
never scores with an unverified model.
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
from datetime import UTC, datetime

from threadpoolctl import threadpool_limits

from . import logs, tracing
from .api import HttpApi, create_app
from .config import Settings
from .registry import ModelRefused, load_verified
from .service import DeliveryFailed, DetectionService

EXIT_MODEL_REFUSED = 3


def main() -> int:
    logs.configure()
    log = logging.getLogger("detection_service")
    settings = Settings.from_env()
    try:
        model = load_verified(
            settings.registry_dir,
            settings.model_name,
            settings.model_version,
            allow_staged=settings.allow_staged,
            loaded_at=datetime.now(UTC),
        )
    except ModelRefused as err:
        log.error("model %s/%s refused: %s", settings.model_name, settings.model_version, err)
        return EXIT_MODEL_REFUSED
    if model.status == "STAGED":
        log.warning(
            "serving STAGED model %s: allowed for dev and CI only (DETECTION_ALLOW_STAGED)", model.version
        )
    # One BLAS/OpenMP thread per worker (ADR-0018 point 6): micro-batches are small, and a thread pool per
    # call costs more than the model itself. Applied after the model loaded its native libraries.
    limits = threadpool_limits(limits=1)
    provider = tracing.configure()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    service = DetectionService(settings, model)
    api = None
    if settings.http_port:
        app = create_app(
            service.health,
            service.metrics.registry,
            service.predict_http.submit,
            model.info,
            service.predict_http.observe,
        )
        api = HttpApi(settings.http_host, settings.http_port, app).start()
        log.info("HTTP on port %d", api.port)
    try:
        service.run(stop)
    except DeliveryFailed as err:
        log.error("stopping without commit: %s", err)
        return 1
    finally:
        if api is not None:
            api.stop()
        provider.shutdown()  # sends the spans still in the buffer
        limits.restore_original_limits()
    return 0


if __name__ == "__main__":
    sys.exit(main())
