-- Schema v1, part 2 (week 6, FR-ANA-02): continuous aggregates of spec 8.4.
--   cagg_service_1m   per service and minute (exactly the spec's statement)
--   cagg_service_5m   built on cagg_service_1m (hierarchical)
--   cagg_service_1h   built on cagg_service_5m (hierarchical)
--   cagg_instance_1m  per instance and minute (instance drill-down, top-N query)
-- They store sums, counts and maxima, never averages: an average is sum / samples at query time, so the
-- hierarchy rolls up exactly. Real-time aggregation is on (materialized_only = false): the freshest bucket
-- is computed from the raw rows at query time (spec 8.4 design notes).
-- Retention (spec 8.4): 1-minute aggregates 180 days, 1-hour aggregates 2 years; 5-minute: 1 year (not in
-- the spec, chosen between the two).

CREATE MATERIALIZED VIEW cagg_service_1m
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 minute', event_time) AS bucket,
       service_name,
       count(*)                               AS samples,
       sum(cpu_usage_pct)                     AS cpu_sum,
       max(cpu_usage_pct)                     AS cpu_max,
       sum(mem_used_bytes::double precision / mem_limit_bytes) AS mem_ratio_sum,
       sum(http_p95_ms)                       AS latency_sum,
       max(http_p95_ms)                       AS latency_max,
       sum(http_error_pct)                    AS error_sum,
       sum(active_threads)                    AS threads_sum,
       count(*) FILTER (WHERE is_anomaly)     AS anomaly_count,
       max(anomaly_prob)                      AS anomaly_prob_max
FROM telemetry_event
GROUP BY bucket, service_name
WITH NO DATA;

SELECT add_continuous_aggregate_policy('cagg_service_1m',
    start_offset      => INTERVAL '2 hours',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');

CREATE MATERIALIZED VIEW cagg_service_5m
WITH (timescaledb.continuous) AS
SELECT time_bucket('5 minutes', bucket) AS bucket,
       service_name,
       sum(samples)          AS samples,
       sum(cpu_sum)          AS cpu_sum,
       max(cpu_max)          AS cpu_max,
       sum(mem_ratio_sum)    AS mem_ratio_sum,
       sum(latency_sum)      AS latency_sum,
       max(latency_max)      AS latency_max,
       sum(error_sum)        AS error_sum,
       sum(threads_sum)      AS threads_sum,
       sum(anomaly_count)    AS anomaly_count,
       max(anomaly_prob_max) AS anomaly_prob_max
FROM cagg_service_1m
GROUP BY 1, service_name
WITH NO DATA;

SELECT add_continuous_aggregate_policy('cagg_service_5m',
    start_offset      => INTERVAL '1 day',
    end_offset        => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes');

CREATE MATERIALIZED VIEW cagg_service_1h
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', bucket) AS bucket,
       service_name,
       sum(samples)          AS samples,
       sum(cpu_sum)          AS cpu_sum,
       max(cpu_max)          AS cpu_max,
       sum(mem_ratio_sum)    AS mem_ratio_sum,
       sum(latency_sum)      AS latency_sum,
       max(latency_max)      AS latency_max,
       sum(error_sum)        AS error_sum,
       sum(threads_sum)      AS threads_sum,
       sum(anomaly_count)    AS anomaly_count,
       max(anomaly_prob_max) AS anomaly_prob_max
FROM cagg_service_5m
GROUP BY 1, service_name
WITH NO DATA;

SELECT add_continuous_aggregate_policy('cagg_service_1h',
    start_offset      => INTERVAL '3 days',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');

CREATE MATERIALIZED VIEW cagg_instance_1m
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 minute', event_time) AS bucket,
       instance_id,
       service_name,
       count(*)                               AS samples,
       sum(cpu_usage_pct)                     AS cpu_sum,
       max(cpu_usage_pct)                     AS cpu_max,
       sum(mem_used_bytes::double precision / mem_limit_bytes) AS mem_ratio_sum,
       sum(http_p95_ms)                       AS latency_sum,
       max(http_p95_ms)                       AS latency_max,
       sum(http_error_pct)                    AS error_sum,
       sum(active_threads)                    AS threads_sum,
       count(*) FILTER (WHERE is_anomaly)     AS anomaly_count,
       max(anomaly_prob)                      AS anomaly_prob_max
FROM telemetry_event
GROUP BY bucket, instance_id, service_name
WITH NO DATA;

SELECT add_continuous_aggregate_policy('cagg_instance_1m',
    start_offset      => INTERVAL '2 hours',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');

ALTER MATERIALIZED VIEW cagg_service_1m  SET (timescaledb.materialized_only = false);
ALTER MATERIALIZED VIEW cagg_service_5m  SET (timescaledb.materialized_only = false);
ALTER MATERIALIZED VIEW cagg_service_1h  SET (timescaledb.materialized_only = false);
ALTER MATERIALIZED VIEW cagg_instance_1m SET (timescaledb.materialized_only = false);

SELECT add_retention_policy('cagg_service_1m',  INTERVAL '180 days');
SELECT add_retention_policy('cagg_instance_1m', INTERVAL '180 days');
SELECT add_retention_policy('cagg_service_5m',  INTERVAL '1 year');
SELECT add_retention_policy('cagg_service_1h',  INTERVAL '2 years');
