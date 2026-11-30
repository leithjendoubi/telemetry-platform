"""JSON logs on stdout (spec 12.1, NFR-OBS-01), in the same ECS shape as the Spring Boot services.

One line per record, for example:
{"@timestamp":"2026-11-05T15:00:00.123Z","log":{"level":"INFO","logger":"detection_service"},
 "process":{"thread":{"name":"MainThread"}},"service":{"name":"detection-service","version":"0.1.0"},
 "message":"...","ecs":{"version":"8.11"}}
Inside an OpenTelemetry span the line also carries "trace_id" and "span_id" as top-level fields: the names
the OpenTelemetry Java agent writes into the Spring services' logs, so one search finds an event everywhere
(ADR-0013).
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

from opentelemetry import trace

from . import __version__

SERVICE = "detection-service"


class EcsJsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        moment = datetime.fromtimestamp(record.created, UTC)
        doc: dict[str, object] = {
            "@timestamp": moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z",
            "log": {"level": record.levelname, "logger": record.name},
            "process": {"thread": {"name": record.threadName}},
            "service": {"name": SERVICE, "version": __version__},
            "message": record.getMessage(),
            "ecs": {"version": "8.11"},
        }
        trace_id, span_id = getattr(record, "trace_id", None), getattr(record, "span_id", "")
        if not trace_id:  # the handler runs in the logging thread, so the current span is the caller's
            ctx = trace.get_current_span().get_span_context()
            if ctx.is_valid:
                trace_id, span_id = format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")
        if trace_id:
            doc["trace_id"] = trace_id
            doc["span_id"] = span_id
        if record.exc_info:
            doc["error"] = {"stack_trace": self.formatException(record.exc_info)}
        return json.dumps(doc, ensure_ascii=False, separators=(",", ":"))


def configure(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(EcsJsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
