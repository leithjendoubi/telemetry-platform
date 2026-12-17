# ADR-0020: alerting service (week 12)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-17
- Context: week 12 of spec 16.2 (alerting service; key outputs AT-05 first pass, AT-06, AT-07). Spec 6.5, 7.3
  (Alert aggregate), 7.4 (hexagonal packages), 7.5 (state machine, Figure 4), 8.2 (alerting API), 8.3
  (`alert.state-changed.v1`, `feedback.label.v1`), 8.4 (`alerting_db`), FR-ALR-01..07.

## Decisions

1. **Service** `services/alerting-service`: Java 21, Spring Boot 3.5 MVC on virtual threads, Spring Data JPA for
   the aggregate, JdbcTemplate for the outbox, list queries and the SSE poll, Spring Kafka, Flyway, `alerting_db`
   with the `alerting` role only (database per service). Port 8086. Packages of spec 7.4: `domain` has no
   framework import, `application` holds the use cases and their ports, `adapters.in` (Kafka, web, scheduling)
   and `adapters.out` (persistence, Kafka, webhook) depend on it, never the other way round; six ArchUnit rules
   enforce it, plus the rule of ADR-0006 against the Spring features of the accepted CVEs.
2. **State machine** (spec 7.5, Figure 4) in the `Alert` aggregate: a new alert is OPEN, or SUPPRESSED when an
   active rule matches its service or instance. OPEN -> ACKNOWLEDGED; OPEN/ACKNOWLEDGED -> FALSE_POSITIVE
   (override, reason of at least 5 characters, label 0); OPEN/ACKNOWLEDGED/SUPPRESSED -> RESOLVED (episode closed).
   An override CONFIRMED (from OPEN, ACKNOWLEDGED or RESOLVED, once per alert) gives label 1 and keeps the state.
   FALSE_POSITIVE and RESOLVED are final; every other command is 409. Severity (spec 7.3): CRITICAL when the peak
   probability is at least 0.95 and the episode has lasted at least 3 minutes; it never goes down.
3. **Idempotent on the episode (FR-ALR-01).** One alert per `episodeId` (unique index). A repeated OPENED, an
   UPDATED without a new peak or later time, or a CLOSED of a resolved alert changes nothing and writes nothing.
   With detection's replay-stable episode ids (ADR-0019) a replayed record never creates a second alert.
4. **Episodes that never close.** Detection keeps open episodes in memory (ADR-0019) and never has two open on one
   instance. So (a) a new OPENED resolves older non-final alerts of the same instance ("superseded by episode X"),
   and (b) a job resolves alerts that have had no episode record for 24 h. Both are written with actor `system`
   and the reason in the timeline.
5. **Transactional outbox (FR-ALR-05).** The alert row, its timeline entries (`alert_event`, append-only, a trigger
   refuses UPDATE and DELETE: FR-ALR-02) and the outbox rows are written in one database transaction. The
   timeline id is taken from the sequence first, so the stored Kafka payload contains its own `timelineId`. A
   relay polls every 250 ms (`FOR UPDATE SKIP LOCKED`), sends in id order with the idempotent producer, and marks
   rows published only after the broker's acknowledgement, and only the acknowledged prefix: a failed send is
   retried next round, so records may be sent twice but never lost or reordered. Consumers deduplicate on
   `timelineId`. Metrics: pending rows, age of the oldest, publish delay.
6. **Kafka input.** Records are checked against `anomaly-episode.1.0.json` (the contract file of the library) and
   for time order; a bad record goes to `anomaly.episode.v1.dlq` with the error in headers. Database errors are
   retried (every 2 s, offsets not committed), never dead-lettered.
7. **Webhook (FR-ALR-06).** Slack-compatible `{"text": ...}` for every alert raised OPEN, never for SUPPRESSED (AT-07).
   The `notification` row is written in the same transaction as the alert; a sender delivers due rows with
   exponential backoff (1 s doubling, at most 5 min) and gives up after 10 attempts. No URL = no rows, no sender.
8. **API (FR-ALR-07)**, contract `openapi/alerting-api.yaml` first: list with cursor pagination
   (`(raised_at, id)`, base64url), detail with timeline, acknowledge, override, suppressions (TTL 15 min .. 7 days,
   scope SERVICE or INSTANCE; a CHECK constraint keeps the same limits in the database), errors as RFC 9457
   problem details (400, 404, 409; a concurrent change is 409 through the JPA version).
9. **Live stream (SSE).** One event per timeline entry, `id` = timeline id. The stream polls the database every
   250 ms instead of listening in memory, so every instance sees every change and `Last-Event-ID` resumes from the
   database. Sequence ids can commit out of order: a missing id is waited for up to 2 s, then skipped. Heartbeat
   every 15 s; at most 200 streams (429 above).
10. **No authentication yet.** JWT (Keycloak) comes in week 15 and RBAC in week 17. Until then the actor is the
    `X-Actor` header (default `anonymous`, checked against a name pattern) and the role is recorded as OPERATOR.
    The service must not be exposed beyond the development machine before week 15; README says so.
11. **AT-05 by a live fault.** The simulator gets `live --inject S6:<instance>@<minutes>[/<ramp minutes>]`: a
    non-self-healing incident added to the schedule (drawn incidents that would overlap it on that instance are
    dropped), visible in `--incidents-out` with an id ending in 9001. The smoke test injects S6 on
    `checkout-api-07` at minute 15 with a 12-minute ramp (detection needs 15 minutes of history, ADR-0019) and
    runs 40 virtual minutes. AT-06 and AT-07 send contract-valid episode records to Kafka themselves, so they do
    not depend on what the model detects; AT-07's expiry is simulated by moving the rule's times back in the
    database (the API keeps the 15-minute minimum).

## Verification

- 52 unit tests (domain state machine, suppression rules, use cases with in-memory ports, contract records,
  parser, webhook backoff, cursor) and 12 integration tests against real Kafka and TimescaleDB (Testcontainers):
  AT-06, AT-07 with expiry, idempotency, supersede, dead letter, webhook retry, SSE resume, problem details,
  paging, append-only trigger, metrics. Coverage 91.7 % lines / 81.8 % branches. Planted bugs caught: acknowledge
  allowed from SUPPRESSED, SUPPRESSED alerts notified.
- Contract tests (simulator suite): both new schemas with their examples, the OpenAPI document; planted bugs
  caught (an unknown state in the OpenAPI enum, the label as a free integer).
- Simulator: 6 tests for `--inject` (parse, schedule replacement, contract-valid record, SLO breach exactly at the
  recorded failure, live onset relative to the run's start); planted bug caught (onset ignoring the minute).
- Smoke test: see README "Honest status".

## Consequences

- One relay per database: with several alerting instances, `SKIP LOCKED` keeps them from sending the same row at
  once, but ordering across instances is not guaranteed. Scale-out needs a leader (week 14 or later).
- An alert can be raised up to 24 h after its episode silently ended (detection restart) before the fallback
  resolves it; supersede shortens that when the instance has a new episode.
- The webhook URL is not secret yet (environment variable); with a real Slack URL it must move to a secret.
