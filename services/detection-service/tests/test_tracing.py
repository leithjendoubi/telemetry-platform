"""Trace context in and out of Kafka headers, and trace IDs in the JSON logs (ADR-0013). No Kafka needed."""

from __future__ import annotations

import json
import logging

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace import SpanKind

from detection_service import logs, tracing

PARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


def test_child_span_continues_the_trace_of_the_header():
    tracer = TracerProvider().get_tracer("test")
    ctx = tracing.extract([("traceparent", PARENT.encode()), ("producer", b"gateway")])
    with tracer.start_as_current_span("x", context=ctx, kind=SpanKind.CONSUMER) as span:
        out = dict(tracing.inject())
        own_span_id = format(span.get_span_context().span_id, "016x")
    version, trace_id, span_id, flags = out["traceparent"].decode().split("-")
    assert (version, trace_id, flags) == ("00", "0af7651916cd43dd8448eb211c80319c", "01")
    assert span_id == own_span_id != "b7ad6b7169203331"


def test_record_without_traceparent_starts_a_new_trace():
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("x", context=tracing.extract([("producer", b"gateway")])):
        trace_id = dict(tracing.inject())["traceparent"].decode().split("-")[1]
    assert trace_id != "0af7651916cd43dd8448eb211c80319c" and int(trace_id, 16) != 0


def test_broken_traceparent_is_ignored_not_fatal():
    tracer = TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("x", context=tracing.extract([("traceparent", b"\xff garbage")])):
        assert dict(tracing.inject())["traceparent"].startswith(b"00-")


def test_logs_inside_a_span_carry_its_ids():
    tracer = TracerProvider().get_tracer("test")
    record = logging.LogRecord("detection_service", logging.INFO, __file__, 1, "hello", (), None)
    with tracer.start_as_current_span("x", context=tracing.extract([("traceparent", PARENT.encode())])) as s:
        doc = json.loads(logs.EcsJsonFormatter().format(record))
        span_id = format(s.get_span_context().span_id, "016x")
    assert doc["trace_id"] == "0af7651916cd43dd8448eb211c80319c"
    assert doc["span_id"] == span_id
    outside = json.loads(logs.EcsJsonFormatter().format(record))
    assert "trace_id" not in outside


def test_configure_without_exporter():
    provider = tracing.configure({"OTEL_TRACES_EXPORTER": "none"})
    try:
        assert provider.resource.attributes["service.name"] == "detection-service"
    finally:
        provider.shutdown()


def test_configure_with_otlp_exporter():
    provider = tracing.configure({})
    try:
        assert provider._active_span_processor._span_processors, "OTLP exporter installed"
    finally:
        provider.shutdown()
