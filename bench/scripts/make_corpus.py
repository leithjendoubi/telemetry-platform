"""Request corpus for the JMeter plans (spec 9.1 D4: pre-rendered payloads derived from the fleet simulator).

    simulator\\.venv\\Scripts\\python bench\\scripts\\make_corpus.py --requests 60000 --out corpus.tsv

One line per HTTP request: `<API key>\\t<JSON body>\\t<line number>`, a batch with ONE event (spec 4.2: L1
and L2 send one event per request; --events-per-request 50 gives the L2b variant). The events are the
simulator's fleet (seed 42 by default, faults and confounders included) in time order, ending one minute
before now, so every timestamp is inside the gateway's 24-hour window when the run starts soon after. The
same seed and end minute give the same corpus; eventIds are unique, so a run's accounting (BM-06) can count
every event. JMeter writes the line number of every request it sent into its results
(`sample_variables=line`): when a run ends, some threads have read a line they never send while others
already sent later lines, so "the first N lines" is not what was sent (week 11: 3 of 90,129).
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "simulator" / "src"))

from fleet_sim.config import FleetConfig  # noqa: E402
from fleet_sim.model import FleetModel, iso_ms  # noqa: E402

DEFAULT_CONFIG = ROOT / "simulator" / "configs" / "default.yaml"
MAX_AGE_S = 23 * 3600  # stay well inside the gateway's 24-hour window


def events_backwards(model: FleetModel, end_s: int, count: int) -> list[tuple[int, dict]]:
    """`count` events (service index, event) of the newest intervals before end_s, returned oldest first."""
    cfg = model.config
    out: list[tuple[int, dict]] = []
    step_s = cfg.interval_seconds
    tick = end_s // step_s * step_s - step_s
    while len(out) < count:
        if end_s - tick > MAX_AGE_S:
            raise ValueError(f"{count} events do not fit into 23 hours of this fleet; ask for fewer")
        day, offset = divmod(tick, 86_400)
        step = offset // step_s
        interval: list[tuple[int, dict]] = []
        for s in range(cfg.services):
            sd = model.service_day(s, day)
            for inst in range(cfg.instances_per_service):
                event = sd.event_at(inst, step)
                if event is not None:
                    interval.append((s, event))
        out[:0] = interval  # older intervals go in front
        tick -= step_s
    return out[-count:]


def render(model: FleetModel, events: list[tuple[int, dict]], per_request: int, sent_at: str) -> list[str]:
    """One line per request. With several events per request, each request holds events of ONE service (one
    agent), taken in time order within that service; every event appears exactly once."""
    cfg = model.config
    if per_request == 1:
        groups = [[item] for item in events]
    else:
        by_service: dict[int, list[tuple[int, dict]]] = {}
        for item in events:
            by_service.setdefault(item[0], []).append(item)
        groups = [
            chunk[i : i + per_request]
            for chunk in by_service.values()
            for i in range(0, len(chunk), per_request)
        ]
        groups.sort(key=lambda g: g[0][1]["timestamp"])
    lines = []
    for n, group in enumerate(groups):
        service = group[0][0]
        batch = {
            "schemaVersion": "1.0",
            "batchId": str(uuid.uuid5(uuid.NAMESPACE_URL, f"corpus/{cfg.seed}/{sent_at}/{n}")),
            "agent": {"agentId": cfg.agent_id(service), "agentVersion": cfg.agent_version, "sentAt": sent_at},
            "events": [e for _, e in group],
        }
        lines.append(f"{cfg.api_key(service)}\t{json.dumps(batch, separators=(',', ':'))}\t{n}")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--requests",
        type=int,
        required=True,
        help="HTTP requests (lines); a minimum with --events-per-request > 1 (one agent per line)",
    )
    parser.add_argument("--events-per-request", type=int, default=1, help="1 for L1/L2, 50 for L2b")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--seed", type=int, help="override the simulator seed (default: configs/default.yaml)"
    )
    args = parser.parse_args(argv)
    cfg = FleetConfig.from_yaml(DEFAULT_CONFIG)
    if args.seed is not None:
        cfg = replace(cfg, seed=args.seed)
    # B5 late/duplicate deliveries belong to live agents, not to a load corpus of unique events
    cfg = replace(cfg, late_rate=0.0, duplicate_rate=0.0)
    model = FleetModel(cfg)
    now = datetime.now(UTC)
    end_s = int(now.timestamp()) // 60 * 60 - 60
    events = events_backwards(model, end_s, args.requests * args.events_per_request)
    lines = render(model, events, args.events_per_request, iso_ms(end_s * 1000))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")
    first, last = events[0][1]["timestamp"], events[-1][1]["timestamp"]
    print(f"{len(lines):,} requests, {len(events):,} events from {first} to {last} -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
