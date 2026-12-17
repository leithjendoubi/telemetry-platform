"""Prometheus metrics of the detection service (spec 12.2, NFR-OBS-01).

Each DetectionMetrics owns its own registry, so two services in one test process never share counters.
Names follow the gateway and analytics services: <service>_<thing>_<unit>, with a constant label
service="detection-service" (Micrometer's common tag on the Java side).

Spec 12.2 lists for detection: events consumed and scored, inference latency by stage, micro-batch size,
consumer lag, warm-up events, positive-prediction ratio, PSI per feature, active model version, open
episodes. PSI (drift, FR-DET-08, S) arrives in week 17. Latency segments of spec 4.3: LAT-MODEL is the
"model" stage (one predict_proba per micro-batch, BM-07); LAT-INF is detection_inference_latency_seconds
(per event, consumption to scored record, BM-08) and detection_predict_duration_seconds (POST /v1/predict).
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, ProcessCollector

SERVICE = "detection-service"

# inference stages, measured per micro-batch: decode+validate, window store, feature set v1, predict_proba,
# produce+flush+commit
STAGES = ("parse", "window", "features", "model", "publish")
EPISODE_TYPES = ("OPENED", "UPDATED", "CLOSED")


class DetectionMetrics:
    def __init__(self, model_version: str, feature_set_version: str) -> None:
        self.registry = CollectorRegistry()
        r, label = self.registry, ["service"]
        ProcessCollector(registry=r)  # process_cpu_seconds_total, process_resident_memory_bytes (Linux only)
        self.consumed = Counter(
            "detection_events_consumed", "Records read from the input topic", label, registry=r
        ).labels(SERVICE)
        self.scored = Counter(
            "detection_events_scored", "Records scored and published", label, registry=r
        ).labels(SERVICE)
        self.dead_lettered = Counter(
            "detection_events_dead_lettered", "Poison records copied to the DLQ", label, registry=r
        ).labels(SERVICE)
        self.positive = Counter(
            "detection_predictions_positive", "Scored events with isAnomaly=true", label, registry=r
        ).labels(SERVICE)
        self.warmup = Counter(
            "detection_events_warmup", "Scored events flagged as warm-up", label, registry=r
        ).labels(SERVICE)
        self.batch_size = Histogram(
            "detection_batch_size",
            "Records per micro-batch",
            label,
            buckets=(1, 2, 4, 8, 16, 32, 48, 64, 100),
            registry=r,
        ).labels(SERVICE)
        self._stage = Histogram(
            "detection_inference_duration_seconds",
            "Time per micro-batch and stage",
            ["service", "stage"],
            buckets=(
                0.0005,
                0.001,
                0.0025,
                0.005,
                0.0075,
                0.01,
                0.015,
                0.02,
                0.03,
                0.05,
                0.1,
                0.25,
                0.5,
                1,
                5,
            ),
            registry=r,
        )
        self.stage = {s: self._stage.labels(SERVICE, s) for s in STAGES}
        self.inference_latency = Histogram(
            "detection_inference_latency_seconds",
            "LAT-INF of spec 4.3: per event, from consumption to its scored record being produced (BM-08)",
            label,
            buckets=(0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 1, 2),
            registry=r,
        ).labels(SERVICE)
        self.out_of_order = Counter(
            "detection_samples_out_of_order",
            "Late or duplicate samples: scored, not stored in the window, kept out of the episode policy",
            label,
            registry=r,
        ).labels(SERVICE)
        self.cold_starts = Counter(
            "detection_window_cold_starts",
            "Windows (re)started: first sample of an instance, or after a gap of more than 5 min",
            label,
            registry=r,
        ).labels(SERVICE)
        self.instances = Gauge(
            "detection_window_instances", "Instances with a window in memory", label, registry=r
        ).labels(SERVICE)
        self.open_episodes = Gauge(
            "detection_episodes_open", "Anomaly episodes currently open", label, registry=r
        ).labels(SERVICE)
        self._episodes = Counter(
            "detection_episode_events",
            "anomaly.episode.v1 records published, by type",
            ["service", "type"],
            registry=r,
        )
        self.episodes = {t: self._episodes.labels(SERVICE, t) for t in EPISODE_TYPES}
        self.scoring_delay = Histogram(
            "detection_scoring_delay_seconds",
            "Time from the gateway's receivedAt to scoring (SLO-2: 95 % within 3 s, spec 12.4)",
            label,
            buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30, 60, 300),
            registry=r,
        ).labels(SERVICE)
        self._predict = Histogram(
            "detection_predict_duration_seconds",
            "POST /v1/predict, request to response inside the service (LAT-INF of spec 4.3)",
            ["service", "status"],
            buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.5, 1),
            registry=r,
        )
        self.lag = Gauge(
            "detection_consumer_lag_records",
            "Records not yet consumed, summed over the assigned partitions",
            label,
            registry=r,
        ).labels(SERVICE)
        Gauge(
            "detection_model_info",
            "Active model (value is always 1; the labels carry the versions)",
            ["service", "model_version", "feature_set_version"],
            registry=r,
        ).labels(SERVICE, model_version, feature_set_version).set(1)

    def predict_timer(self, status: int) -> Histogram:
        return self._predict.labels(SERVICE, str(status))
