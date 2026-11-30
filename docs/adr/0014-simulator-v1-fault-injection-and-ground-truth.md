# ADR-0014: simulator v1, fault injection and ground truth

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05);
  nothing here changes the spec stack or a contract in a breaking way.
- Date: 2026-11-30
- Context: week 6 (spec 16.2), FR-SIM-01..04, spec 9.1 (S1-S7, B1-B5, D1) and 9.2 (labels).

## Decisions

1. **Ground truth contract first.** `libs/telemetry-contracts/schemas/ground-truth-incident.1.0.json`: one JSONL line per
   incident with `onset`, `failure` (null when self-healing), `recovery`, and every affected instance with its own times
   (S7 lists all instances of all services it reached). Rules JSON Schema cannot express (time order, S7 >= 2 services,
   ramp ranges of spec 9.1) live in `fleet_sim.groundtruth.rule_errors`, used by the tests and later by the harness.
2. **Labels as two columns**, never a third label value: `label` (1 in `[onset + 2 min, recovery]`) and
   `label_excluded` (grace zone and 10-min recovery buffer), so a sum of `label` is always a count of positives. Plus
   `scenario` (S1..S7 or B1..B3) and `incident_id` for leave-one-fault-type-out and error analysis.
3. **Determinism across days.** Incidents of day d are a pure function of (seed, config, d), drawn for the whole fleet.
   A service-day applies the incidents of d-1 and d, so an incident crossing midnight is continuous. Non-overlap per
   instance (including the 10-min buffer) is checked against day d-1's *candidates after the same-day filter*, which
   never depends on d-2: any day can be generated alone and in any order (tested).
4. **The breach starts exactly at the recorded failure.** During the ramp, latency and errors climb only towards values
   just below the SLO (900 ms, 4 %); the incident tips over at `failure` (its own 1,300-1,600 ms / 7-12 % targets) and
   recovers. This keeps `t_failure` exact for lead-time evaluation (spec 9.2) instead of "somewhere near the end of the
   ramp". S1 fails by memory: the ratio reaches 0.978 at `failure` (OOM), then the instance restarts. Self-healing
   incidents peak at 40-70 % of the way and never breach. Tests check the first 60-s breach is within one sample of
   `failure`, that self-healing incidents and normal traffic never breach, and every scenario's signature.
5. **Prevalence.** `incidents_per_day: 180` gives 1.49 % positive events over D1's 10 days (spec: 1.0-2.0 %, about
   1.5 %); S7 has weight 0.25 because one cascade covers 20-30 instances. A test computes it from the schedule.
6. **Confounders before incidents.** B1 spikes multiply requests, network and CPU but leave latency and errors exactly
   as they were (tested bit for bit). B2 restarts instances one after the other (memory reset, a 30-s blip below the
   SLO). B3 runs on the same instances every night at about the same time. They are labelled normal (`label` 0).
7. **B5 delivery noise.** Jitter keeps each sample inside its interval (order preserved). Late (0.25 %) and duplicated
   (0.25 %) deliveries are per-row columns `delay_ms` / `duplicate`; dataset rows stay unique. Live mode sends late
   events up to 20 intervals later and duplicates again in the next batch, so the pipeline's idempotency is exercised
   on every smoke test: rows = accepted - duplicates (local run: 119 duplicates, 99 late, 70/70).
8. **Code defaults are the plain v0 fleet**; `configs/default.yaml` is D1. With all rates at 0 the metrics are
   identical to v0 (tested), so earlier datasets stay reproducible.

## Consequences

- The default config now drops 2 % of samples: tests that need exact volumes set `drop_rate` 0.
- `failure` is a modelling choice: the "tipping point" makes lead time well defined, at the price of a sharper step at
  the breach than some real incidents show. Documented for the thesis.
- Confounder episodes are only visible in the `scenario` column (no separate file); add one if the harness needs it.
