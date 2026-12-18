"""The Kafka loop: consume telemetry.raw.v1, score, publish telemetry.scored.v1 + anomaly.episode.v1, commit.

One turn = one micro-batch (FR-DET-02): at most `max_batch` (64) records, or what arrived within
`batch_wait_s` (20 ms) of the first one. The micro-batch is scored with ONE predict_proba call (scorer.py),
every valid record gives one scored record, and the episode policy may add anomaly.episode.v1 records.

Delivery guarantee: at-least-once (spec ADR-007).
    micro-batch -> produce the outputs -> flush (wait for broker acks) -> commit the consumer offsets.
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
from .api import LoopHealth
from .config import Settings
from .episodes import EpisodeBook
from .metrics import DetectionMetrics
from .predict import HttpPredictor
from .registry import LoadedModel
from .scorer import Scorer
from .scoring import RAW_SCHEMA, PoisonRecord, iso_ms, load_predict_validator, load_validator, parse_raw
from .windows import WindowStore

log = logging.getLogger("detection_service")

PRODUCER_NAME = f"detection-service/{__version__}"
EVENT_TYPE = "TelemetryScored"
EPISODE_EVENT_TYPES = {
    "OPENED": "AnomalyEpisodeOpened",
    "UPDATED": "AnomalyEpisodeUpdated",
    "CLOSED": "AnomalyEpisodeClosed",
}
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
    episodes: int = 0

    def line(self) -> str:
        return (
            f"consumed={self.consumed} scored={self.scored} dead_lettered={self.dead_lettered} "
            f"episodes={self.episodes} batches={self.batches}"
        )


@dataclass
class _Valid:
    msg: Message
    raw: dict[str, Any]
    consumed_s: float  # perf_counter when the consume call returned it (LAT-INF start)
    consumed_ns: int  # wall clock of the same moment (span start)


class DetectionService:
    def __init__(
        self,
        settings: Settings,
        model: LoadedModel,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        tracer: trace.Tracer | None = None,
    ):
        self.settings = settings
        self.model = model
        self.clock = clock
        self.tracer = tracer or trace.get_tracer("detection_service", __version__)
        self.stats = Stats()
        self.metrics = DetectionMetrics(model.version, model.feature_set_version)
        self.health = LoopHealth()
        self.validator = load_validator(settings.contracts_dir, RAW_SCHEMA)
        self.store = WindowStore(settings.max_instances)
        self.scorer = Scorer(model, self.store)
        self.episodes = EpisodeBook(model.episode_policy, min_history=settings.episode_min_history)
        self.predict_http = HttpPredictor(
            model, load_predict_validator(settings.contracts_dir), self.metrics, clock, settings.max_instances
        )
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
        self._reset_batch_counts()

    # ------------------------------------------------------------------ main loop
    def run(self, stop: threading.Event) -> Stats:
        s = self.settings
        self.consumer.subscribe([s.input_topic])
        self.health.subscribed = True
        log.info(
            "consuming %s (group %s) -> %s + %s, dlq %s, kafka %s, model %s/%s (%s)",
            s.input_topic,
            s.group_id,
            s.output_topic,
            s.episode_topic,
            s.dlq_topic,
            s.bootstrap_servers,
            self.model.name,
            self.model.version,
            self.model.status,
        )
        next_stats = time.monotonic() + s.stats_interval_s
        try:
            while not stop.is_set():
                self._heartbeat()
                messages, consumed_at = self.consume_micro_batch()
                if messages:
                    self.process_batch(messages, consumed_at)
                if time.monotonic() >= next_stats:
                    self.update_lag()
                    log.info("stats %s", self.stats.line())
                    next_stats = time.monotonic() + s.stats_interval_s
        finally:
            self.close()
        log.info("stopped: %s", self.stats.line())
        return self.stats

    def consume_micro_batch(self) -> tuple[list[Message], list[tuple[float, int]]]:
        """Up to max_batch records: wait up to poll_timeout_s for the first, then at most batch_wait_s for the
        rest (FR-DET-02). Returns the records and, per record, when it was dequeued (t_cons of spec 4.3).

        librdkafka's consume(n, timeout) returns only when it has n records or the timeout has passed, so
        asking for 64 at once held every record until 64 had arrived (week-11 BM-08 rehearsal: all
        micro-batches were full at 250 events/s, about 250 ms of waiting). Hence: wait for ONE record, take
        what is already fetched without waiting, and wait for one more at a time until the 20-ms deadline."""
        s = self.settings
        messages = list(self.consumer.consume(num_messages=1, timeout=s.poll_timeout_s))
        stamp = (time.perf_counter(), time.time_ns())
        consumed_at = [stamp] * len(messages)
        if not messages:
            return messages, consumed_at
        deadline = stamp[0] + s.batch_wait_s
        while len(messages) < s.max_batch:
            more = self.consumer.consume(num_messages=s.max_batch - len(messages), timeout=0)
            if not more:
                left = deadline - time.perf_counter()
                if left <= 0:
                    break
                more = self.consumer.consume(num_messages=1, timeout=left)
                if not more:
                    break
            stamp = (time.perf_counter(), time.time_ns())
            messages += more
            consumed_at += [stamp] * len(more)
        return messages, consumed_at

    def process_batch(
        self, messages: list[Message], consumed_at: list[tuple[float, int]] | None = None
    ) -> None:
        if consumed_at is None:
            consumed_at = [(time.perf_counter(), time.time_ns())] * len(messages)
        self._delivery_errors.clear()
        handled = 0
        valid: list[_Valid] = []
        t0 = time.perf_counter()
        for msg, (at_s, at_ns) in zip(messages, consumed_at, strict=True):
            error = msg.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(error)
            self.stats.consumed += 1
            self.metrics.consumed.inc()
            handled += 1
            try:
                valid.append(_Valid(msg, parse_raw(msg.value(), self.validator), at_s, at_ns))
            except PoisonRecord as err:
                with self._span(msg, at_ns) as span:
                    span.set_status(Status(StatusCode.ERROR, "poison record"))
                    self._dead_letter(msg, str(err))
        if handled == 0:
            return
        parse_s = time.perf_counter() - t0
        out_of_order, cold = self.store.out_of_order, self.store.cold_starts
        scored, timings = self.scorer.score([v.raw for v in valid])
        t_publish = time.perf_counter()
        now = self.clock()
        scored_at = iso_ms(now)
        latencies: list[float] = []
        for v, result in zip(valid, scored, strict=True):
            with self._span(v.msg, v.consumed_ns) as span:
                span.set_attribute("telemetry.event_id", v.raw["eventId"])
                record = dict(v.raw)
                record["prediction"] = result.prediction
                record["scoredAt"] = scored_at
                episode = self.episodes.update(v.raw, result, scored_at)
                latencies.append(time.perf_counter() - v.consumed_s)
                self._produce(self.settings.output_topic, v.raw, record, EVENT_TYPE)
                if episode is not None:
                    span.add_event(
                        "anomaly.episode", {"type": episode["type"], "episodeId": episode["episodeId"]}
                    )
                    self._produce(
                        self.settings.episode_topic, v.raw, episode, EPISODE_EVENT_TYPES[episode["type"]]
                    )
                    self._batch_episodes.append(episode["type"])
            self._delays.append((now - _parse_instant(v.raw["receivedAt"])).total_seconds())
            self._batch_positive += result.positive
            self._batch_warmup += bool(result.prediction["warmup"])
            self._batch_scored += 1
            self.producer.poll(0)  # serve delivery callbacks while producing
        self.stats.scored += len(scored)
        remaining = self.producer.flush(self.settings.flush_timeout_s)
        if remaining or self._delivery_errors:
            raise DeliveryFailed(f"{remaining} records unacknowledged, errors: {self._delivery_errors[:3]}")
        self.consumer.commit(asynchronous=False)
        self.stats.batches += 1
        self.stats.episodes += len(self._batch_episodes)
        # counters move only after the commit, so /metrics never counts work that will be redone
        m = self.metrics
        m.stage["parse"].observe(parse_s)
        m.stage["window"].observe(timings.window_s)
        m.stage["features"].observe(timings.features_s)
        m.stage["model"].observe(timings.model_s)
        m.stage["publish"].observe(time.perf_counter() - t_publish)
        m.batch_size.observe(handled)
        m.scored.inc(self._batch_scored)
        m.dead_lettered.inc(self._batch_dead)
        m.positive.inc(self._batch_positive)
        m.warmup.inc(self._batch_warmup)
        m.out_of_order.inc(self.store.out_of_order - out_of_order)
        m.cold_starts.inc(self.store.cold_starts - cold)
        m.instances.set(len(self.store))
        m.open_episodes.set(self.episodes.open_count)
        for kind in self._batch_episodes:
            m.episodes[kind].inc()
        for latency in latencies:
            m.inference_latency.observe(latency)
        for delay in self._delays:
            m.scoring_delay.observe(max(delay, 0.0))
        self._reset_batch_counts()

    def _reset_batch_counts(self) -> None:
        self._batch_scored = self._batch_dead = self._batch_positive = self._batch_warmup = 0
        self._delays: list[float] = []
        self._batch_episodes: list[str] = []

    def _span(self, msg: Message, start_ns: int) -> Any:
        """CONSUMER span of one record that continues the producer's trace (ADR-0013); it starts when the
        record was consumed, so its duration is the record's LAT-INF."""
        return self.tracer.start_as_current_span(
            f"{msg.topic()} process",
            context=tracing.extract(_headers_of(msg)),
            kind=SpanKind.CONSUMER,
            start_time=start_ns,
            attributes={
                "messaging.system": "kafka",
                "messaging.operation.type": "process",
                "messaging.destination.name": msg.topic() or "",
                "messaging.destination.partition.id": str(msg.partition()),
                "messaging.kafka.offset": msg.offset() or 0,
                "messaging.consumer.group.name": self.settings.group_id,
            },
        )

    def _produce(self, topic: str, raw: dict[str, Any], value: dict[str, Any], event_type: str) -> None:
        headers: Headers = [
            ("event-type", event_type.encode()),
            ("schema-version", SCHEMA_VERSION.encode()),
            ("produced-at", iso_ms(self.clock()).encode()),
            ("producer", PRODUCER_NAME.encode()),
            *tracing.inject(),  # traceparent of the current span: consumers continue the same trace
        ]
        self.producer.produce(
            topic,
            key=raw["resource"]["instanceId"].encode("utf-8"),
            value=json.dumps(value, separators=(",", ":")).encode("utf-8"),
            headers=headers,
            on_delivery=self._on_delivery,
        )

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
