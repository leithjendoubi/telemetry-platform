"""Live mode (FR-SIM-01, FR-SIM-03): act like the fleet's monitoring agents and POST batches to the gateway.

One agent per service ("agent-<service>"). Every interval each agent sends ONE batch holding the samples
of its instances (10 events with the default fleet), exactly like a real agent would.

Time compression
----------------
speed = 1    real time. Event timestamps are "now".
speed = N    N times faster. The gateway rejects timestamps older than 24 h or more than 5 min in the
             future (spec 8.1), so a compressed run starts in the PAST: it begins at (now - N x duration)
             and ends at "now". That is why --duration is required when speed > 1 and N x duration
             must stay below 23 hours.

Agent behaviour on errors (spec 8.1): 429 and 503 and network errors are retried with jittered
exponential backoff and Retry-After is respected. Any other error status means the data can never be
valid, so it is counted and NOT retried.
"""

from __future__ import annotations

import contextlib
import json
import math
import random
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import numpy as np

from .groundtruth import SCENARIOS
from .model import MAX_DELAY_STEPS, FleetModel, ServiceDay, iso_ms

MAX_COMPRESSED_WINDOW_S = 23 * 3600
RETRYABLE = {429, 503}
MAX_RETRY_AFTER_S = 30.0


@dataclass
class LiveStats:
    batches_sent: int = 0
    events_sent: int = 0
    accepted: int = 0
    rejected: int = 0
    retries: int = 0
    failed_batches: int = 0
    late: int = 0  # B5: events of an earlier interval, accepted in a later batch
    duplicates: int = 0  # B5: second copies accepted (the database keeps one: rows = accepted - duplicates)
    status_counts: Counter = field(default_factory=Counter)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def add(self, **kw: int) -> None:
        with self._lock:
            for key, value in kw.items():
                setattr(self, key, getattr(self, key) + value)

    def count_status(self, status: int) -> None:
        with self._lock:
            self.status_counts[status] += 1

    def summary(self) -> str:
        statuses = ", ".join(f"{k}x{v}" for k, v in sorted(self.status_counts.items())) or "none"
        return (
            f"batches={self.batches_sent} events={self.events_sent} accepted={self.accepted} "
            f"rejected={self.rejected} retries={self.retries} failed_batches={self.failed_batches} "
            f"late={self.late} duplicates={self.duplicates} http_status=[{statuses}]"
        )


@dataclass(frozen=True)
class Injection:
    """--inject SCENARIO:INSTANCE@MINUTE[/RAMP]: a fault MINUTE minutes after the run's virtual start."""

    scenario: str
    instance_id: str
    onset_minutes: float
    ramp_minutes: float

    @staticmethod
    def parse(text: str) -> Injection:
        m = re.fullmatch(r"(S[1-6]):([a-z0-9-]+-\d{2})@(\d+(?:\.\d+)?)(?:/(\d+(?:\.\d+)?))?", text)
        if m is None:
            raise ValueError(
                f"--inject {text!r}: expected e.g. S6:checkout-api-07@15/12 (minute, ramp minutes)"
            )
        spec = SCENARIOS[m.group(1)]
        ramp = float(m.group(4)) if m.group(4) else (spec.ramp_min_s + spec.ramp_max_s) / 120
        return Injection(m.group(1), m.group(2), float(m.group(3)), ramp)


class LiveRunner:
    def __init__(
        self,
        model: FleetModel,
        url: str,
        speed: float = 1.0,
        duration: float | None = None,
        workers: int = 16,
        timeout: float = 10.0,
        max_retries: int = 5,
        backoff_base: float = 0.5,
        batch_seed: int | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        log: Callable[[str], None] | None = None,
        inject: list[Injection] | None = None,
    ):
        if urllib.parse.urlsplit(url).scheme not in ("http", "https"):
            raise ValueError("url must start with http:// or https://")
        if speed <= 0:
            raise ValueError("speed must be positive")
        if speed > 1 and duration is None:
            raise ValueError("--duration is required when speed > 1 (the run starts in the past)")
        if duration is not None and speed * duration > MAX_COMPRESSED_WINDOW_S:
            raise ValueError("speed x duration must stay below 23 hours (the gateway rejects older events)")
        self.model, self.cfg = model, model.config
        self.url, self.speed, self.duration = url, speed, duration
        self.workers, self.timeout = workers, timeout
        self.max_retries, self.backoff_base = max_retries, backoff_base
        self.clock, self.sleep = clock, sleep
        self.log = log or (lambda _m: None)
        self.stats = LiveStats()
        self._rng = random.Random(model.config.seed if batch_seed is None else batch_seed)
        self._stop = threading.Event()
        self._first_step: int | None = None  # first interval of the run (set by run)
        self._extras: dict[str, tuple[int, int]] = {}  # batchId -> (late, duplicates) inside it
        self.window_ms: tuple[int, int] | None = None  # virtual time covered by the last run
        self.inject = list(inject or [])
        self.injected: list = []  # the Incidents added by run() (ground truth of AT-05)

    def stop(self) -> None:
        self._stop.set()

    # ---------------------------------------------------------------- batches
    def _at(self, service_idx: int, global_step: int) -> tuple[ServiceDay, int]:
        """Service-day and step of a global interval number (intervals since 1970-01-01)."""
        day, step = divmod(global_step, self.cfg.steps_per_day)
        return self.model.service_day(service_idx, day), step

    def _sent_in_run(self, global_step: int) -> bool:
        """Was this interval's batch part of this run? (Late and repeated samples of earlier ones are not.)"""
        return self._first_step is None or global_step >= self._first_step

    def build_batch(self, service_idx: int, tick_start_s: int) -> dict | None:
        """The batch an agent sends at the END of the interval [tick_start_s, tick_start_s + interval).

        It holds the instances' samples of this interval that are on time, plus (B5) samples of earlier
        intervals that arrive late now, plus a second copy of the previous interval's duplicated samples.
        """
        cfg, interval_ms = self.cfg, self.cfg.interval_seconds * 1000
        now = tick_start_s // cfg.interval_seconds
        sd, step = self._at(service_idx, now)
        events = [
            e
            for inst in range(cfg.instances_per_service)
            if sd.delay_ms[inst, step] == 0 and (e := sd.event_at(inst, step)) is not None
        ]
        late = repeats = 0
        for k in range(1, MAX_DELAY_STEPS + 1):
            if not self._sent_in_run(now - k):
                break
            sd_k, step_k = self._at(service_idx, now - k)
            for inst in np.flatnonzero(sd_k.delay_ms[:, step_k] == k * interval_ms):
                if (e := sd_k.event_at(int(inst), step_k)) is not None:
                    events.append(e)
                    late += 1
        if self._sent_in_run(now - 1):
            sd_d, step_d = self._at(service_idx, now - 1)
            for inst in np.flatnonzero(sd_d.duplicate[:, step_d]):
                if (e := sd_d.event_at(int(inst), step_d)) is not None:
                    events.append(e)
                    repeats += 1
        if not events:
            return None
        batch_id = str(uuid.UUID(int=self._rng.getrandbits(128), version=4))
        self._extras[batch_id] = (late, repeats)
        return {
            "schemaVersion": "1.0",
            "batchId": batch_id,
            "agent": {
                "agentId": cfg.agent_id(service_idx),
                "agentVersion": cfg.agent_version,
                "sentAt": iso_ms((tick_start_s + cfg.interval_seconds) * 1000),
            },
            "events": events,
        }

    # ---------------------------------------------------------------- sending
    def _post(self, api_key: str, body: bytes) -> tuple[int, float | None, dict | None]:
        """One HTTP attempt: (status, retry_after_s, parsed JSON or None). Status 0 = network error."""
        # the scheme is checked in __init__ (http/https only), so no file: or custom URL can be opened
        request = urllib.request.Request(  # noqa: S310
            self.url,
            data=body,
            method="POST",
            headers={"Content-Type": "application/json", "X-API-Key": api_key},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:  # noqa: S310
                return response.status, None, _json_or_none(response.read())
        except urllib.error.HTTPError as err:
            retry_after = None
            raw = err.headers.get("Retry-After") if err.headers else None
            if raw:
                with contextlib.suppress(ValueError):
                    retry_after = min(float(raw), MAX_RETRY_AFTER_S)
            return err.code, retry_after, _json_or_none(err.read())
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
            return 0, None, None

    def send_batch(self, service_idx: int, batch: dict) -> None:
        body = json.dumps(batch, separators=(",", ":")).encode("utf-8")
        api_key = self.cfg.api_key(service_idx)
        late, repeats = self._extras.pop(batch["batchId"], (0, 0))
        attempt = 0
        while True:
            status, retry_after, payload = self._post(api_key, body)
            self.stats.count_status(status)
            if status == 202:
                self.stats.add(
                    batches_sent=1,
                    events_sent=len(batch["events"]),
                    accepted=int((payload or {}).get("accepted", 0)),
                    rejected=int((payload or {}).get("rejected", 0)),
                    late=late,
                    duplicates=repeats,
                )
                return
            if status in RETRYABLE or status == 0:
                attempt += 1
                if attempt > self.max_retries:
                    self.stats.add(failed_batches=1)
                    return
                # jitter spreads the backoff only; Retry-After is a minimum the agent must respect (spec 8.1)
                backoff = self.backoff_base * 2 ** (attempt - 1) * self._rng.uniform(0.5, 1.5)
                self.stats.add(retries=1)
                self.sleep(max(retry_after or 0.0, backoff))
                continue
            # 400, 401, 403, 413, 415, 422 ...: retrying cannot help
            self.stats.add(failed_batches=1)
            self.log(f"batch {batch['batchId']} for {batch['agent']['agentId']} refused with HTTP {status}")
            return

    # ---------------------------------------------------------------- main loop
    def run(self) -> LiveStats:
        cfg, interval = self.cfg, self.cfg.interval_seconds
        wall_start = self.clock()
        window = None if self.duration is None else self.speed * self.duration
        # speed > 1 always comes with a duration (checked in __init__), so window is set then
        virtual_start = wall_start - (window if self.speed > 1 and window is not None else 0.0)
        virtual_end = None if window is None else virtual_start + window
        tick_start = math.floor(virtual_start / interval) * interval
        self._first_step = tick_start // interval
        for inj in self.inject:  # AT-05: faults at a chosen minute of this run's virtual time
            onset_s = tick_start + round(inj.onset_minutes * 60 / interval) * interval
            ramp_s = round(inj.ramp_minutes * 60 / interval) * interval
            incident = self.model.inject(inj.scenario, inj.instance_id, int(onset_s) * 1000, int(ramp_s))
            self.injected.append(incident)
            self.log(
                f"injected {incident.incident_id} ({inj.scenario}) on {inj.instance_id}: "
                f"onset +{inj.onset_minutes:g}"
                f" min, failure +{inj.onset_minutes + ramp_s / 60:g} min of the run"
            )

        self.log(
            f"live run: {cfg.services} agents, {cfg.instances} instances, speed x{self.speed:g}, "
            f"{'until stopped' if self.duration is None else f'{self.duration:g} s'} -> {self.url}"
        )
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            while not self._stop.is_set():
                tick_end = tick_start + interval
                if virtual_end is not None and tick_end > virtual_end:
                    break
                # wait (in real time) until the virtual clock reaches the end of this interval
                wait = wall_start + (tick_end - virtual_start) / self.speed - self.clock()
                if wait > 0:
                    self.sleep(wait)
                futures = []
                for s in range(cfg.services):
                    batch = self.build_batch(s, tick_start)
                    if batch is not None:
                        futures.append(pool.submit(self.send_batch, s, batch))
                for future in futures:
                    future.result()
                tick_start = tick_end
        self.window_ms = (self._first_step * interval * 1000, int(tick_start) * 1000)
        self.log("live run finished: " + self.stats.summary())
        return self.stats


def _json_or_none(raw: bytes) -> dict | None:
    try:
        value = json.loads(raw.decode("utf-8"))
        return value if isinstance(value, dict) else None
    except (ValueError, UnicodeDecodeError):
        return None
