"""End-to-end smoke test of the walking skeleton (spec 16.2 week 4, gate G1).

    simulator -> gateway -> telemetry.raw.v1 -> detection (model) -> telemetry.scored.v1 + anomaly.episode.v1
              -> analytics -> TimescaleDB -> query API
              -> alerting -> alerting_db -> outbox -> alert.state-changed.v1, feedback.label.v1, webhook

It starts the compose stack, sends traffic with the simulator, then reconciles every hop:
the number of events the gateway accepted must be the number of records on both topics, the number of rows in
telemetry_event (with no duplicates), and the query endpoint must return the stored points. The simulator
injects one S6 fault (AT-05); the acceptance tests AT-02..AT-07 run after the reconciliation.

Run it with the simulator's Python, from the repository root (PowerShell):

    simulator\\.venv\\Scripts\\python bench\\scripts\\smoke_test.py --clean

--clean first runs `docker compose down -v`, which DELETES all Kafka and TimescaleDB data of this stack, so
the counts start from zero. Without --clean the stack must already be empty, or the test refuses to run:
the simulator is deterministic, so leftovers from earlier runs would make the counts meaningless.

--obs also starts the observability profile (Tempo, Prometheus, Grafana) and finally checks the Grafana
dashboards and one end-to-end trace in Tempo (bench/scripts/check_dashboards.py).

Exit code 0 = every check passed.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = [
    "docker",
    "compose",
    "-f",
    str(ROOT / "infra/compose/docker-compose.yml"),
    "--profile",
    "core",
    "--env-file",
    str(ROOT / ".env"),
]
KAFKA = "telemetry-kafka"
DB = "telemetry-timescaledb"
KAFKA_BIN = "/opt/kafka/bin"
GATEWAY = "http://localhost:8081"
ANALYTICS = "http://localhost:8082"
ANALYTICS_B1 = "http://localhost:8087"  # baseline B1, profile bench (week 14)
DETECTION = "http://localhost:8084"
ALERTING = "http://localhost:8086"
MODEL_VERSION = "1.0.0-rc.2"  # the registered model compose serves (DETECTION_MODEL_VERSION)
# AT-05: a slow downstream on one instance, 15 virtual minutes into the run (the model needs 15 minutes of
# history first, ADR-0019), with a 12-minute ramp: the failure is at minute 27 of the 40-minute run
AT05_INSTANCE = "checkout-api-07"
AT05_INJECT = f"S6:{AT05_INSTANCE}@15/12"


# ---------------------------------------------------------------- small helpers


def run(cmd: list[str], **kw) -> str:
    # commands are fixed lists built in this file (docker, the simulator); no shell, no outside input
    result = subprocess.run(cmd, capture_output=True, text=True, **kw)  # noqa: S603
    if result.returncode != 0:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(cmd)}\n{result.stdout}\n{result.stderr}"
        )
    return result.stdout


def sql_in(database: str, query: str) -> str:
    return run(["docker", "exec", DB, "psql", "-U", "postgres", "-d", database, "-tAc", query]).strip()


def sql(query: str) -> str:
    return sql_in("analytics_db", query)


def topic_records(topic: str) -> int:
    """Records ever written to a topic = sum of the end offsets of its partitions."""
    out = run(
        [
            "docker",
            "exec",
            KAFKA,
            f"{KAFKA_BIN}/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:19092",
            "--topic",
            topic,
        ]
    )
    return sum(int(line.rsplit(":", 1)[1]) for line in out.splitlines() if line.count(":") >= 2)


def group_lag(group: str) -> int | None:
    """Total lag of a consumer group, or None if the group has not committed anything yet."""
    out = run(
        [
            "docker",
            "exec",
            KAFKA,
            f"{KAFKA_BIN}/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:19092",
            "--describe",
            "--group",
            group,
        ]
    )
    rows = [line.split() for line in out.splitlines() if line.strip()]
    header = next((row for row in rows if "LAG" in row), None)
    if header is None:
        return None
    i = header.index("LAG")
    lags = [row[i] for row in rows if row is not header and len(row) > i]
    if not lags or all(x == "-" for x in lags):
        return None
    return sum(int(x) for x in lags if x != "-")


def http_json(url: str) -> dict:
    if not url.startswith("http://localhost:"):
        raise ValueError(f"unexpected URL {url}")
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 - checked just above
        return json.loads(response.read())


def prometheus_value(url: str, series: str) -> float | None:
    """Value of one series (name plus labels, as written in the exposition text) at a /metrics URL."""
    if not url.startswith("http://localhost:"):
        raise ValueError(f"unexpected URL {url}")
    with urllib.request.urlopen(url, timeout=10) as response:  # noqa: S310 - checked just above
        for line in response.read().decode("utf-8").splitlines():
            if line.startswith(series + " "):
                return float(line.rsplit(" ", 1)[1])
    return None


def container_health(name: str) -> str:
    return run(["docker", "inspect", "-f", "{{.State.Health.Status}}", name]).strip()


def log(message: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)


class Checks:
    def __init__(self):
        self.rows: list[tuple[str, object, object, bool]] = []

    def equal(self, name: str, expected, actual) -> None:
        self.rows.append((name, expected, actual, expected == actual))

    def true(self, name: str, ok: bool, detail: object = "") -> None:
        self.rows.append((name, "yes", detail if detail != "" else ("yes" if ok else "no"), ok))

    def report(self) -> bool:
        width = max(len(r[0]) for r in self.rows)
        print()
        print(f"{'check'.ljust(width)}  {'expected':>10}  {'actual':>10}  result")
        print("-" * (width + 36))
        for name, expected, actual, ok in self.rows:
            print(f"{name.ljust(width)}  {expected!s:>10}  {actual!s:>10}  {'PASS' if ok else 'FAIL'}")
        passed = all(r[3] for r in self.rows)
        print("-" * (width + 36))
        verdict = "PASSED" if passed else "FAILED"
        print(f"SMOKE TEST {verdict}: {sum(r[3] for r in self.rows)}/{len(self.rows)} checks")
        return passed


# ---------------------------------------------------------------- the test


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--clean", action="store_true", help="docker compose down -v first (DELETES the stack's data)"
    )
    parser.add_argument("--no-build", action="store_true", help="do not rebuild the service images")
    parser.add_argument(
        "--obs", action="store_true", help="also start profile obs and check dashboards and traces"
    )
    parser.add_argument("--speed", type=float, default=60)
    parser.add_argument("--duration", type=float, default=40)
    parser.add_argument(
        "--instances", type=int, default=350, help="instances of the simulator config (default fleet)"
    )
    parser.add_argument("--services", type=int, default=35)
    parser.add_argument(
        "--timeout", type=float, default=180, help="seconds to wait for the pipeline to drain"
    )
    args = parser.parse_args()

    from alerting_acceptance import WebhookSink

    # the alerting service notifies this receiver (FR-ALR-06); compose reads the URL from the environment
    with WebhookSink() as sink:
        os.environ["ALERTING_WEBHOOK_URL"] = sink.container_url
        return smoke(args, sink)


def smoke(args: argparse.Namespace, sink) -> int:
    compose = [*COMPOSE, "--profile", "obs"] if args.obs else COMPOSE

    # 1. stack up, from a clean state
    if args.clean:
        log("docker compose down -v  (deleting this stack's Kafka and TimescaleDB volumes)")
        run([*compose, "down", "-v"])
    log("docker compose up -d --wait" + ("" if args.no_build else " --build"))
    run([*compose, "up", "-d", "--wait", *([] if args.no_build else ["--build"])], timeout=900)

    existing_rows = int(sql("SELECT count(*) FROM telemetry_event"))
    existing_raw = topic_records("telemetry.raw.v1")
    if existing_rows or existing_raw:
        log(f"not a clean start: {existing_rows} rows, {existing_raw} raw records present. Use --clean.")
        return 2
    log("stack is up and empty")

    # 2. traffic
    log(f"simulator: live --speed {args.speed:g} --duration {args.duration:g} --inject {AT05_INJECT}")
    wall_start = datetime.now(UTC)
    env = dict(os.environ, PYTHONPATH=str(ROOT / "simulator" / "src"))
    incidents_file = Path(tempfile.gettempdir()) / f"smoke-incidents-{os.getpid()}.jsonl"
    sim_out = run(
        [
            sys.executable,
            "-m",
            "fleet_sim",
            "live",
            "--speed",
            str(args.speed),
            "--duration",
            str(args.duration),
            "--url",
            f"{GATEWAY}/api/v1/telemetry/ingest",
            "--inject",
            AT05_INJECT,
            "--incidents-out",
            str(incidents_file),
        ],
        cwd=ROOT / "simulator",
        env=env,
        timeout=args.duration + 120,
    )
    summary = sim_out.strip().splitlines()[-1]
    log(summary)
    numbers = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", summary)}
    accepted = numbers["accepted"]
    # B5 (spec 9.1): the agents deliver some events twice; Kafka carries both copies, the table keeps one
    expected_rows = accepted - numbers["duplicates"]

    # 3. wait until the last hop has caught up (rows stop changing and equal the expected count, or timeout)
    log(f"waiting for the pipeline to drain (up to {args.timeout:g} s)")
    deadline = time.monotonic() + args.timeout
    rows, previous = -1, -2
    while time.monotonic() < deadline:
        rows = int(sql("SELECT count(*) FROM telemetry_event"))
        if rows == expected_rows and rows == previous:
            break
        previous = rows
        time.sleep(3)
    log(f"telemetry_event rows: {rows}")

    # 4. reconcile every hop
    c = Checks()
    c.equal("simulator: accepted = sent", numbers["events"], accepted)
    c.equal("simulator: rejected", 0, numbers["rejected"])
    c.equal("simulator: failed batches", 0, numbers["failed_batches"])
    c.equal("kafka telemetry.raw.v1 records", accepted, topic_records("telemetry.raw.v1"))
    c.equal("kafka telemetry.scored.v1 records", accepted, topic_records("telemetry.scored.v1"))
    c.equal("kafka telemetry.raw.v1.dlq records", 0, topic_records("telemetry.raw.v1.dlq"))
    c.equal("kafka telemetry.scored.v1.dlq records", 0, topic_records("telemetry.scored.v1.dlq"))
    c.equal("lag of group detection", 0, group_lag("detection"))
    c.equal("lag of group analytics-writer", 0, group_lag("analytics-writer"))
    # alerting (week 12): one alert per episode detection opened, nothing dead-lettered (FR-ALR-01)
    deadline = time.monotonic() + 60
    while group_lag("alerting-service") != 0 and time.monotonic() < deadline:
        time.sleep(2)
    c.equal("lag of group alerting-service", 0, group_lag("alerting-service"))
    c.equal("kafka anomaly.episode.v1.dlq records", 0, topic_records("anomaly.episode.v1.dlq"))
    opened = prometheus_value(
        f"{DETECTION}/metrics", 'detection_episode_events_total{service="detection-service",type="OPENED"}'
    )
    c.equal(
        "alerts = episodes opened by detection",
        int(opened or 0),
        int(sql_in("alerting_db", "SELECT count(*) FROM alert")),
    )
    c.equal(
        "outbox rows all published",
        "0",
        sql_in("alerting_db", "SELECT count(*) FROM outbox WHERE published_at IS NULL"),
    )
    c.true(
        "simulator: some events delivered twice (B5)", numbers["duplicates"] > 0, str(numbers["duplicates"])
    )
    c.equal("db rows = accepted - duplicates (idempotent writer)", expected_rows, rows)
    c.equal("db distinct event_id", rows, int(sql("SELECT count(DISTINCT event_id) FROM telemetry_event")))
    c.equal(
        "db instances", args.instances, int(sql("SELECT count(DISTINCT instance_id) FROM telemetry_event"))
    )
    c.equal(
        "db services", args.services, int(sql("SELECT count(DISTINCT service_name) FROM telemetry_event"))
    )
    c.equal(
        f"db rows scored by model {MODEL_VERSION}",
        rows,
        # constant of this script, not input
        int(sql(f"SELECT count(*) FROM telemetry_event WHERE model_version = '{MODEL_VERSION}'")),  # noqa: S608
    )
    c.equal(
        "db rows with received_at <= scored_at",
        rows,
        int(sql("SELECT count(*) FROM telemetry_event WHERE received_at <= scored_at")),
    )

    # 5. read one instance back over HTTP: same points as in the database
    instance = sql("SELECT instance_id FROM telemetry_event ORDER BY instance_id LIMIT 1")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", instance):  # contract identifier pattern
        raise ValueError(f"unexpected instance id {instance!r}")
    db_points = int(sql(f"SELECT count(*) FROM telemetry_event WHERE instance_id = '{instance}'"))  # noqa: S608
    window_from = (
        wall_start - timedelta(seconds=args.speed * args.duration) - timedelta(minutes=1)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    window_to = (datetime.now(UTC) + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    series = http_json(
        f"{ANALYTICS}/api/v1/analytics/instances/{instance}/series"
        f"?metric=cpuUsagePercent&from={window_from}&to={window_to}"
    )
    times = [p["time"] for p in series["points"]]
    c.equal(f"api points of {instance}", db_points, len(series["points"]))
    c.true("api points in time order", times == sorted(times) and len(times) > 0)
    c.equal("api truncated", False, series["truncated"])

    # 5b. query API v1 (week 14): fleet overview, and a service series from the continuous aggregates
    fleet = http_json(f"{ANALYTICS}/api/v1/analytics/services")
    recent = (
        "SELECT count(DISTINCT service_name) FROM telemetry_event "
        "WHERE event_time > now() - interval '5 minutes'"
    )
    c.equal("api fleet overview: services of the last 5 min", int(sql(recent)), len(fleet["services"]))
    service = sql(f"SELECT service_name FROM telemetry_event WHERE instance_id = '{instance}' LIMIT 1")  # noqa: S608
    in_window = (
        f"SELECT count(*) FROM telemetry_event WHERE service_name = '{service}' "  # noqa: S608
        f"AND event_time >= date_trunc('minute', timestamptz '{window_from}') AND event_time < '{window_to}'"
    )
    # late deliveries reach the aggregate at the next refresh-policy run (every minute): retry for 2 minutes
    deadline, samples, expected = time.monotonic() + 120, -1, 0
    while time.monotonic() < deadline:
        expected = int(sql(in_window))
        svc = http_json(
            f"{ANALYTICS}/api/v1/analytics/services/{service}/series"
            f"?metric=cpuUsagePercent&from={window_from}&to={window_to}&granularity=1m"
        )
        samples = sum(p["samples"] for p in svc["points"])
        if samples == expected:
            break
        time.sleep(10)
    c.equal(f"api service series of {service}: samples = rows", expected, samples)

    # 6. health of the services
    c.equal("gateway /health/ready", "UP", http_json(f"{GATEWAY}/health/ready")["status"])
    c.equal("analytics /health/ready", "UP", http_json(f"{ANALYTICS}/health/ready")["status"])
    c.equal("detection /health/ready", "UP", http_json(f"{DETECTION}/health/ready")["status"])
    c.equal("detection container health", "healthy", container_health("telemetry-detection-service"))
    c.equal("alerting /health/ready", "UP", http_json(f"{ALERTING}/health/ready")["status"])
    c.equal("alerting container health", "healthy", container_health("telemetry-alerting-service"))
    model = http_json(f"{DETECTION}/v1/model")
    c.equal("detection /v1/model version (FR-DET-06)", MODEL_VERSION, model["version"])
    registered = ROOT / "ml" / "registry" / "telemetry-anomaly" / MODEL_VERSION / "manifest.json"
    manifest = json.loads(registered.read_text(encoding="utf-8"))
    c.equal("detection /v1/model files verified (all of the manifest)", manifest["files"], model["files"])
    c.equal("detection /v1/model episode policy (week 13)", manifest["episodePolicy"], model["episodePolicy"])

    # 7. metrics (FR-ING-09): the gateway counted exactly what it accepted, in the real container
    c.equal(
        "gateway /metrics events accepted",
        float(accepted),
        prometheus_value(f"{GATEWAY}/metrics", 'gateway_events_accepted_total{service="ingestion-gateway"}'),
    )
    c.equal(
        "detection /metrics events scored",
        float(accepted),
        prometheus_value(
            f"{DETECTION}/metrics", 'detection_events_scored_total{service="detection-service"}'
        ),
    )
    episodes = sum(
        prometheus_value(
            f"{DETECTION}/metrics",
            f'detection_episode_events_total{{service="detection-service",type="{kind}"}}',
        )
        or 0.0
        for kind in ("OPENED", "UPDATED", "CLOSED")
    )
    c.equal(
        "kafka anomaly.episode.v1 records = detection /metrics",
        int(episodes),
        topic_records("anomaly.episode.v1"),
    )
    c.equal(
        "analytics /metrics rows inserted",
        float(rows),
        prometheus_value(
            f"{ANALYTICS}/metrics", 'analytics_rows_inserted_total{service="analytics-service"}'
        ),
    )

    # 8. traces (ADR-0013): every scored record continues the trace of its raw record
    try:
        from trace_check import check as trace_check
    except ImportError as err:  # confluent-kafka missing: see bench/requirements.txt
        c.true("trace: scored continues raw trace", False, f"not run: {err.name} missing")
    else:
        sample = min(2000, accepted)
        traces = trace_check(limit=sample)
        c.true("trace: raw sample read", traces.raw_read >= sample, f"{traces.raw_read} events")
        c.equal("trace: raw sample found in scored", traces.raw_read, traces.matched)
        c.equal("trace: raw sample with traceparent", traces.matched, traces.with_headers)
        c.equal("trace: scored continues raw trace", traces.matched, traces.continued)

    # 9. acceptance tests AT-02..AT-04 (spec 15), after the reconciliation because they add events
    from acceptance import run_all

    log("acceptance tests AT-02, AT-03, AT-04")
    for check in run_all(lambda q: sql_in("ingestion_db", q), sql, topic_records):
        c.equal(check.name, check.expected, check.actual)

    # 9b. acceptance tests AT-05..AT-07 (alerting, week 12)
    from alerting_acceptance import run_all as alerting_tests

    log("acceptance tests AT-05, AT-06, AT-07")
    for alert_check in alerting_tests(
        incidents_file, AT05_INSTANCE, lambda q: sql_in("alerting_db", q), sink
    ):
        c.equal(alert_check.name, alert_check.expected, alert_check.actual)

    # 10. dashboards and traces (week 5 B3/B4), with --obs only
    if args.obs:
        from check_dashboards import Api, check_grafana, check_tempo

        log("waiting 30 s for Prometheus scrapes and Tempo ingestion")
        time.sleep(30)
        grafana = Api(
            f"http://localhost:{os.environ.get('GRAFANA_PORT', '3001')}",
            "admin",
            os.environ.get("GRAFANA_ADMIN_PASSWORD", "grafana_dev_only"),
        )
        for r in [
            *check_grafana(grafana),
            check_tempo(Api(f"http://localhost:{os.environ.get('TEMPO_PORT', '3200')}")),
        ]:
            c.true(r.name, r.ok, r.detail if not r.ok else "")

    # 11. bulk loader (FR-ANA-05, week 6): a small offline dataset of earlier days, loaded twice
    bulk_checks(c, env)

    return 0 if c.report() else 1


def bulk_checks(c: Checks, env: dict[str, str]) -> None:
    try:
        import bulk_load
    except ImportError as err:  # psycopg missing: see bench/requirements.txt
        c.true("bulk load", False, f"not run: {err.name} missing")
        return
    import tempfile

    start = (datetime.now(UTC) - timedelta(days=3)).date()  # before the live traffic, inside the retention
    with tempfile.TemporaryDirectory() as tmp:
        dataset = Path(tmp) / "smoke-bulk"
        log(f"bulk load: generating 2 days from {start} (3 services x 4 instances)")
        run(
            [
                sys.executable,
                "-m",
                "fleet_sim",
                "generate",
                "--out",
                str(dataset),
                "--start",
                str(start),
                "--days",
                "2",
                "--services",
                "3",
                "--instances",
                "4",
                "--format",
                "parquet",
            ],
            cwd=ROOT / "simulator",
            env=env,
            timeout=300,
        )
        manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
        rows = manifest["totals"]["rows"]
        first = bulk_load.load(dataset, bulk_load.default_dsn(), log=log)
        again = bulk_load.load(dataset, bulk_load.default_dsn(), log=log)
        # baseline B1 (spec 13.3, week 14): its service creates the schema of analytics_b1_db (Flyway db/b1)
        log("starting analytics-b1 (profile bench)")
        run([*COMPOSE, "--profile", "bench", "up", "-d", "--wait", "analytics-b1"], timeout=300)
        b1 = bulk_load.load(dataset, bulk_load.default_dsn("b1"), log=log)
    c.equal("bulk load B1 database: same rows (spec 13.3)", rows, b1.rows_in_table)
    log(f"bulk load: {first.rows_per_second:,.0f} rows/s")
    c.equal("bulk load: rows inserted", rows, first.inserted)
    c.equal("bulk load: rows in table", rows, first.rows_in_table)
    c.equal("bulk load again: nothing inserted (idempotent)", 0, again.inserted)
    end = start + timedelta(days=2)
    # dates computed above, no outside input
    window = f"bucket >= '{start}' AND bucket < '{end}'"
    hourly = f"SELECT coalesce(sum(samples), 0) FROM cagg_service_1h WHERE {window}"  # noqa: S608
    c.equal("bulk load: 1-hour aggregate = rows (hierarchy refreshed)", rows, int(sql(hourly)))
    # same answer from both query paths over the bulk-loaded days (Q5 shape: anomalies per hour, whole fleet)
    q5 = f"/api/v1/analytics/anomalies?from={start}T00:00:00Z&to={end}T00:00:00Z&bucket=1h"
    optimised, naive = http_json(ANALYTICS + q5)["counts"], http_json(ANALYTICS_B1 + q5)["counts"]
    c.equal("query API: B1 and optimised give the same Q5 answer", optimised, naive)
    c.equal("query API: Q5 samples = bulk rows", rows, sum(b["samples"] for b in optimised))


if __name__ == "__main__":
    sys.exit(main())
