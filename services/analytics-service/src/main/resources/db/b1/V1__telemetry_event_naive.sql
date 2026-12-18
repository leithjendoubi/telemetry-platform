-- Baseline B1 of spec 13.3 (week 14): the naive physical design the optimised path is measured against.
-- Same columns as telemetry_event of spec 8.4 and the same primary key, and nothing else: no hypertable
-- (chunking is one of the optimisations of spec 16.2 row 14), no secondary index, no compression, no continuous
-- aggregate. The extension is created by infra/compose/init-db (only for time_bucket in the naive queries).
-- Used only when the service runs with analytics.query.mode=naive and spring.flyway.locations=classpath:db/b1.

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE telemetry_event (
    event_time       timestamptz NOT NULL,
    event_id         uuid        NOT NULL,
    instance_id      text        NOT NULL,
    service_name     text        NOT NULL,
    environment      text        NOT NULL,
    region           text        NOT NULL,
    received_at      timestamptz NOT NULL,
    scored_at        timestamptz NOT NULL,
    cpu_usage_pct    real        NOT NULL,
    mem_used_bytes   bigint      NOT NULL,
    mem_limit_bytes  bigint      NOT NULL,
    net_rx_bps       real        NOT NULL,
    net_tx_bps       real        NOT NULL,
    disk_read_bps    real        NOT NULL,
    disk_write_bps   real        NOT NULL,
    active_threads   integer     NOT NULL,
    http_rps         real        NOT NULL,
    http_error_pct   real        NOT NULL,
    http_p95_ms      real        NOT NULL,
    gc_pause_ms_min  real        NOT NULL,
    anomaly_prob     real        NOT NULL,
    is_anomaly       boolean     NOT NULL,
    is_warmup        boolean     NOT NULL DEFAULT false,
    model_version    text        NOT NULL,
    PRIMARY KEY (instance_id, event_time, event_id)
);
