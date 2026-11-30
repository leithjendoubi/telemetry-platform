"""The Kafka loop: consume telemetry.raw.v1, score, publish telemetry.scored.v1, then commit.

Delivery guarantee: at-least-once (spec ADR-007).
    poll up to max_batch records -> produce one output per record -> flush (wait for broker acks)
    -> commit the consumer offsets.
Offsets are committed only after every output was acknowledged. If the process dies in between, the
records are read again after restart and scored twice; the analytics writer's ON CONFLICT DO NOTHING
makes that harmless. If Kafka refuses an output, the loop stops WITHOUT committing (DeliveryFailed), so
nothing is skipped; the container restarts and resumes from the last commit (spec 6.8).

Poison records (not JSON, or not matching telemetry-raw-event 1.0) are copied to the DLQ with the reason
(FR-DET-10) and the loop moves on. Retrying them could never help, so the attempt count is 1.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from opentelemetry import trace
from opentelemetry.trace import SpanKind, Status, StatusCode

from . import __version__, tracing
from .config import Settings
from .http_api import LoopHealth
from .metrics import DetectionMetrics
from .scoring import (
    RAW_SCHEMA,
    STUB_FEATURE_SET_VERSION,
    STUB_MODEL_VERSION,
    PoisonRecord,
    handle_predict,
    iso_ms,
    load_predict_validator,
    load_validator,
    parse_raw,
    score,
)

log = logging.getLogger("detection_service")

PRODUCER_NAME = f"detection-service/{__version__}"
EVENT_TYPE = "TelemetryScored"
SCHEMA_VERSION = "1.0"


Headers = list[tuple[str, str | bytes | None]]


def _headers_of(msg: Message) -> Headers:
    """Record headers as a list of (name, value); the client may also describe them as a dict."""
    headers = msg.headers()
    if headers is None:
        return []
    if isinstance(headers, dict):
        return list(headers.items())
    return list(headers)


def _parse_instant(text: str) -> datetime:
    """RFC 3339 timestamp of the contracts (receivedAt always ends in Z) as an aware datetime."""
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


class DeliveryFailed(RuntimeError):
    """Kafka did not acknowledge an output record. Offsets were not committed."""


@dataclass
class Stats:
    consumed: int = 0
    scored: int = 0
    dead_lettered: int = 0
    batches: int = 0

    def line(self) -> str:
        return (
            f"consumed={self.consumed} scored={self.scored} "
            f"dead_lettered={self.dead_lettered} batches={self.batches}"
        )


class DetectionStub:
    def __init__(
        self,
        settings: Settings,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        tracer: trace.Tracer | None = None,
    ):
        self.settings = settings
        self.clock = clock
        self.tracer = tracer or trace.get_tracer("detection_service", __version__)
        self.stats = Stats()
        self.metrics = DetectionMetrics(STUB_MODEL_VERSION, STUB_FEATURE_SET_VERSION)
        self.health = LoopHealth()
        self.validator = load_validator(settings.contracts_dir, RAW_SCHEMA)
        self.predict_validator = load_predict_validator(settings.contracts_dir)
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": settings.group_id,
                "client.id": "detection-service",
                "enable.auto.commit": False,  # we commit ourselves, after the outputs are stored
                "auto.offset.reset": "earliest",  # a new group starts at the oldest retained record
                "partition.assignment.strategy": "cooperative-sticky",
            },
            logger=logging.getLogger("librdkafka"),  # JSON logs for the C library too
        )
        self.producer = Producer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "client.id": "detection-service",
                "enable.idempotence": True,  # implies acks=all; client retries never duplicate
                "acks": "all",
                "linger.ms": 5,
                "compression.type": "lz4",
            },
            logger=logging.getLogger("librdkafka"),
        )
        self._delivery_errors: list[str] = []
        self._stage_s: dict[str, float] = {}
        self._reset_batch_counts()

    # ------------------------------------------------------------------ main loop
    def predict_http(self, body: bytes) -> tuple[int, dict[str, Any]]:
        """POST /v1/predict (FR-DET-05): the consumer's scoring function, timed as LAT-INF (BM-08)."""
        started = time.perf_counter()
        status, answer = handle_predict(body, self.predict_validator, self.clock())
        self.metrics.predict_timer(status).observe(time.perf_counter() - started)
        return status, answer

    def run(self, stop: threading.Event) -> Stats:
        s = self.settings
        self.consumer.subscribe([s.input_topic])
        self.health.subscribed = True
        log.info(
            "consuming %s (group %s) -> %s, dlq %s, kafka %s",
            s.input_topic,
            s.group_id,
            s.output_topic,
            s.dlq_topic,
            s.bootstrap_servers,
        )
        next_stats = time.monotonic() + s.stats_interval_s
        try:
            while not stop.is_set():
                self._heartbeat()
                messages = self.consumer.consume(num_messages=s.max_batch, timeout=s.poll_timeout_s)
                if messages:
                    self.process_batch(messages)
                if time.monotonic() >= next_stats:
                    self.update_lag()
                    log.info("stats %s", self.stats.line())
                    next_stats = time.monotonic() + s.stats_interval_s
        finally:
            self.close()
        log.info("stopped: %s", self.stats.line())
        return self.stats

    def process_batch(self, messages: list[Message]) -> None:
        self._delivery_errors.clear()
        self._stage_s = {"parse": 0.0, "score": 0.0}
        handled = 0
        for msg in messages:
            error = msg.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(error)
            self.stats.consumed += 1
            self.metrics.consumed.inc()
            handled += 1
            self._handle(msg)
            self.producer.poll(0)  # serve delivery callbacks while producing
        if handled == 0:
            return
        started = time.perf_counter()
        remaining = self.producer.flush(self.settings.flush_timeout_s)
        if remaining or self._delivery_errors:
            raise DeliveryFailed(f"{remaining} records unacknowledged, errors: {self._delivery_errors[:3]}")
        self.consumer.commit(asynchronous=False)
        self.stats.batches += 1
        # counters move only after the commit, so /metrics never counts work that will be redone
        m = self.metrics
        m.stage["parse"].observe(self._stage_s["parse"])
        m.stage["score"].observe(self._stage_s["score"])
        m.stage["publish"].observe(time.perf_counter() - started)
        m.batch_size.observe(handled)
        m.scored.inc(self._batch_scored)
        m.dead_lettered.inc(self._batch_dead)
        m.positive.inc(self._batch_positive)
        m.warmup.inc(self._batch_warmup)
        for delay in self._delays:
            m.scoring_delay.observe(max(delay, 0.0))
        self._reset_batch_counts()

    def _reset_batch_counts(self) -> None:
        self._batch_scored = self._batch_dead = self._batch_positive = self._batch_warmup = 0
        self._delays: list[float] = []

    def _handle(self, msg: Message) -> None:
        """One record, inside a CONSUMER span that continues the producer's trace (ADR-0013)."""
        with self.tracer.start_as_current_span(
            f"{msg.topic()} process",
            context=tracing.extract(_headers_of(msg)),
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": "kafka",
                "messaging.operation.type": "process",
                "messaging.destination.name": msg.topic() or "",
                "messaging.destination.partition.id": str(msg.partition()),
                "messaging.kafka.offset": msg.offset() or 0,
                "messaging.consumer.group.name": self.settings.group_id,
            },
        ) as span:
            self._handle_in_span(msg, span)

    def _handle_in_span(self, msg: Message, span: trace.Span) -> None:
        t0 = time.perf_counter()
        try:
            raw = parse_raw(msg.value(), self.validator)
        except PoisonRecord as err:
            self._stage_s["parse"] += time.perf_counter() - t0
            span.set_status(Status(StatusCode.ERROR, "poison record"))
            self._dead_letter(msg, str(err))
            return
        span.set_attribute("telemetry.event_id", raw["eventId"])
        t1 = time.perf_counter()
        scored = score(raw, self.clock())
        self._stage_s["parse"] += t1 - t0
        self._stage_s["score"] += time.perf_counter() - t1
        self._delays.append((self.clock() - _parse_instant(raw["receivedAt"])).total_seconds())
        self._batch_positive += bool(scored["prediction"]["isAnomaly"])
        self._batch_warmup += bool(scored["prediction"]["warmup"])
        headers: Headers = [
            ("event-type", EVENT_TYPE.encode()),
            ("schema-version", SCHEMA_VERSION.encode()),
            ("produced-at", iso_ms(self.clock()).encode()),
            ("producer", PRODUCER_NAME.encode()),
            *tracing.inject(),  # traceparent of this span: analytics continues the same trace
        ]
        self.producer.produce(
            self.settings.output_topic,
            key=raw["resource"]["instanceId"].encode("utf-8"),
            value=json.dumps(scored, separators=(",", ":")).encode("utf-8"),
            headers=headers,
            on_delivery=self._on_delivery,
        )
        self.stats.scored += 1
        self._batch_scored += 1

    def _dead_letter(self, msg: Message, reason: str) -> None:
        log.warning(
            "poison record %s[%d]@%d -> %s: %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            self.settings.dlq_topic,
            reason,
        )
        topic = msg.topic() or ""
        headers: Headers = [
            *_headers_of(msg),
            ("dlq-error", reason.encode("utf-8")),
            ("dlq-attempts", b"1"),
            ("dlq-source-topic", topic.encode()),
            ("dlq-source-partition", str(msg.partition()).encode()),
            ("dlq-source-offset", str(msg.offset()).encode()),
            ("producer", PRODUCER_NAME.encode()),
        ]
        self.producer.produce(
            self.settings.dlq_topic,
            key=msg.key(),
            value=msg.value(),
            headers=headers,
            on_delivery=self._on_delivery,
        )
        self.stats.dead_lettered += 1
        self._batch_dead += 1

    def update_lag(self) -> None:
        """Consumer lag = end offset - position, summed over the assigned partitions (spec 12.2)."""
        try:
            assigned = self.consumer.assignment()
            if not assigned:
                self.metrics.lag.set(0)
                return
            total = 0
            for tp in self.consumer.position(assigned):
                low, high = self.consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition), timeout=2, cached=False
                )
                total += max(high - (tp.offset if tp.offset >= 0 else low), 0)
            self.metrics.lag.set(total)
        except KafkaException as err:  # a metric must never stop the pipeline
            log.warning("consumer lag not measured: %s", err)

    def _heartbeat(self) -> None:
        """Proof of life for the probes: the loop is still turning."""
        self.health.turned()
        if self.settings.heartbeat_file is not None:
            self.settings.heartbeat_file.touch()

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self._delivery_errors.append(f"{msg.topic()}: {err}")

    def close(self) -> None:
        try:
            self.producer.flush(self.settings.flush_timeout_s)
        finally:
            self.consumer.close()  # leaves the group cleanly so partitions move at once
