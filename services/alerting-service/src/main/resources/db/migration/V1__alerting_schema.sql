-- alerting_db, schema v1 (spec 8.4; ADR-0020). Owner: the alerting role (database per service).

-- The Alert aggregate (spec 7.3): one row per detection episode (FR-ALR-01).
CREATE TABLE alert (
    id               uuid             PRIMARY KEY,
    episode_id       uuid             NOT NULL UNIQUE,          -- idempotency guard: one alert per episode
    service_name     text             NOT NULL,
    instance_id      text             NOT NULL,
    severity         text             NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    state            text             NOT NULL
                     CHECK (state IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED', 'FALSE_POSITIVE', 'SUPPRESSED')),
    opened_at        timestamptz      NOT NULL,                 -- episode openedAt (event time)
    detected_at      timestamptz      NOT NULL,                 -- detection published the opening record
    raised_at        timestamptz      NOT NULL,                 -- this service stored the alert (SLO-4)
    acknowledged_at  timestamptz,
    closed_at        timestamptz,                               -- episode closedAt (event time)
    last_event_time  timestamptz      NOT NULL,                 -- latest episode event time (episode duration)
    last_record_at   timestamptz      NOT NULL,                 -- when the latest episode record was applied
    peak_probability double precision NOT NULL CHECK (peak_probability BETWEEN 0 AND 1),
    model_version    text             NOT NULL,
    explanation      jsonb            NOT NULL,
    confirmed        boolean          NOT NULL DEFAULT false,
    version          bigint           NOT NULL                  -- optimistic lock
);
CREATE INDEX alert_list_idx ON alert (raised_at DESC, id DESC);
CREATE INDEX alert_state_list_idx ON alert (state, raised_at DESC, id DESC);
CREATE INDEX alert_service_list_idx ON alert (service_name, raised_at DESC, id DESC);
CREATE INDEX alert_live_instance_idx ON alert (instance_id) WHERE state IN ('OPEN', 'ACKNOWLEDGED', 'SUPPRESSED');

-- Append-only timeline (FR-ALR-02): every change and command, with actor, time and reason (audit, FR-ALR-03).
-- id doubles as the SSE event id and the timelineId of alert.state-changed.v1.
CREATE TABLE alert_event (
    id          bigserial   PRIMARY KEY,
    alert_id    uuid        NOT NULL REFERENCES alert (id),
    type        text        NOT NULL,
    from_state  text,
    to_state    text        NOT NULL,
    actor       text        NOT NULL,
    reason      text,
    at          timestamptz NOT NULL,
    payload     jsonb       NOT NULL
);
CREATE INDEX alert_event_alert_idx ON alert_event (alert_id, id);

CREATE FUNCTION alert_event_is_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'alert_event is append-only (audit trail, FR-ALR-02)';
END;
$$;
CREATE TRIGGER alert_event_append_only BEFORE UPDATE OR DELETE ON alert_event
    FOR EACH ROW EXECUTE FUNCTION alert_event_is_append_only();

-- Suppression rules (FR-ALR-03, 04): kept after they end, for the audit.
CREATE TABLE suppression_rule (
    id          uuid        PRIMARY KEY,
    scope_type  text        NOT NULL CHECK (scope_type IN ('SERVICE', 'INSTANCE')),
    scope_value text        NOT NULL,
    expires_at  timestamptz NOT NULL,
    reason      text        NOT NULL,
    created_by  text        NOT NULL,
    created_at  timestamptz NOT NULL,
    active      boolean     NOT NULL,
    ended_at    timestamptz,
    ended_by    text,
    CHECK (expires_at >= created_at + interval '15 minutes' AND expires_at <= created_at + interval '7 days')
);
CREATE INDEX suppression_rule_active_idx ON suppression_rule (scope_type, scope_value) WHERE active;

-- Transactional outbox (FR-ALR-05): written in the same transaction as the change; a relay publishes it.
CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    aggregate_id uuid        NOT NULL,
    topic        text        NOT NULL,
    event_key    text        NOT NULL,
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL,
    published_at timestamptz
);
CREATE INDEX outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;

-- Webhook notifications (FR-ALR-06): one row per alert raised OPEN, retried with exponential backoff.
CREATE TABLE notification (
    id              bigserial   PRIMARY KEY,
    alert_id        uuid        NOT NULL REFERENCES alert (id),
    payload         jsonb       NOT NULL,
    created_at      timestamptz NOT NULL,
    attempts        integer     NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    sent_at         timestamptz,
    gave_up_at      timestamptz,
    last_error      text
);
CREATE INDEX notification_due_idx ON notification (next_attempt_at) WHERE sent_at IS NULL AND gave_up_at IS NULL;
