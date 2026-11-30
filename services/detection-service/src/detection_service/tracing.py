"""OpenTelemetry tracing (spec 6.5, 12.1; ADR-0013).

Every scored record continues the trace that the gateway started: the W3C `traceparent` header of the raw
record is the parent of one CONSUMER span "telemetry.raw.v1 process", and the scored record carries the
traceparent of that span. So one event can be followed gateway -> detection -> analytics in Tempo.

The standard OTEL_* environment variables configure it, as in the Java agent:
  OTEL_TRACES_EXPORTER          otlp (default) or none
  OTEL_EXPORTER_OTLP_ENDPOINT   http://otel-collector:4318 in the image, http://localhost:4318 by default
  OTEL_TRACES_SAMPLER(_ARG)     parentbased_always_on by default: the gateway's decision is kept
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping

from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from . import __version__

SERVICE = "detection-service"
TRACE_HEADERS = ("traceparent", "tracestate")


def configure(environ: Mapping[str, str] | None = None) -> TracerProvider:
    """Install the SDK as the global tracer provider (call once, at start-up)."""
    env = os.environ if environ is None else environ
    provider = TracerProvider(
        resource=Resource.create({"service.name": SERVICE, "service.version": __version__})
    )
    if env.get("OTEL_TRACES_EXPORTER", "otlp") == "otlp":
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    return provider


def extract(headers: Iterable[tuple[str, str | bytes | None]]) -> Context:
    """Trace context of a Kafka record (an empty context when it has none, which starts a new trace)."""
    carrier: dict[str, str] = {}
    for name, value in headers:
        if name in TRACE_HEADERS and value is not None:
            carrier[name] = value.decode("ascii", "replace") if isinstance(value, bytes) else value
    return propagate.extract(carrier)


def inject() -> list[tuple[str, bytes]]:
    """traceparent (and tracestate) of the current span, as Kafka headers."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return [(k, v.encode("ascii")) for k, v in carrier.items() if k in TRACE_HEADERS]
