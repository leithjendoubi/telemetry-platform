-- Schema v1, part 1 (week 6, FR-ANA-02): compression and retention of telemetry_event, as spec 8.4.
-- Classic compress options (spec 8.4 note): segment by instance, newest first inside a segment, so the
-- instance-series query reads few compressed batches. Chunks older than 7 days are compressed, raw rows are
-- dropped after 90 days (spec 8.4, "Retention and data governance").

ALTER TABLE telemetry_event SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'instance_id',
    timescaledb.compress_orderby   = 'event_time DESC'
);

SELECT add_compression_policy('telemetry_event', INTERVAL '7 days');
SELECT add_retention_policy('telemetry_event', INTERVAL '90 days');
