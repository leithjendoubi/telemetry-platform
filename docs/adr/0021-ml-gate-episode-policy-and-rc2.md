# ADR-0021: ML gate, model-owned episode policy and release candidate 1.0.0-rc.2 (week 13)

- Status: accepted. The model's status stays STAGED: VERIFIED needs an independent reviewer's sign-off (spec 9.9), and this
  personal project has no such reviewer.
- Date: 2026-12-18
- Context: week 13 of spec 16.2 (ML gate G3: single evaluation of the release candidate on the test set; unseen
  services, LOFTO and public datasets; model card; gap analysis if needed). Spec 7.3, 9.3-9.9, ML-01..13.

## Problem

rc.1 ranked well (validation PR-AUC 0.984) but raised 19.1 false alerts per 100 instance-days on the validation day;
ML-09 asks for at most 1.0. The false episodes were short and mostly low probability: the threshold rule of spec
9.5 (highest recall at precision >= 0.90) places the threshold (0.054) on the noisy edge, and the default episode
rule (3 of the last 5 positive) opens on that noise.

## Decisions

1. **Keep the spec's threshold rule; tune the episode policy.** Spec 7.3 makes the policy's parameters
   configurable; spec 9.5 fixes the threshold rule. The policy is fitted where the threshold is (validation day,
   spec 9.3 fit scope) by a rule fixed BEFORE the test scoring (`telemetry_ml.policies`): among 3/5, 4/5, 5/5,
   6/8, 8/10, 10/12, 12/15 (closing stays "none of the last 8"), the least strict with validation false alerts
   <= 0.5 per 100 instance-days (half of ML-09), incident recall >= 0.95 and lead-time p10 >= 2 min; otherwise
   the one with the fewest false alerts, reported as infeasible. In-sample on validation, disclosed.
2. **The policy belongs to the model**: manifest field `episodePolicy {openK, openN, closeN}`; the detection
   service applies it (spec 7.3 default for manifests without one) and shows it in `GET /v1/model`
   (`detection-api.yaml` 1.2.0, backward compatible).
3. **rc.2 = rc.1's estimator plus the selected policy.** `telemetry_ml train --version 1.0.0-rc.2` (seed 42)
   produced a `pipeline.joblib` byte-identical to rc.1 (same SHA-256: the training is reproducible, D-08) and
   selected **10 of 12**: validation false alerts 0.34 per 100 instance-days, incident recall 100 %, median lead
   11.2 min. rc.2 is the compose default.
4. **Timing on a shared Windows machine.** The first rc.2 run selected Logistic Regression because the HGB model
   call measured 56 ms (p99) against the 20 ms budget: Windows ran the background process in "efficiency mode"
   (EcoQoS). `telemetry_ml.host` now opts the process out, and `serving_cost` keeps the quietest of 5 rounds of 300
   calls (all rounds are reported). The binding ML-13 figure stays BM-07 inside the image (ADR-0019). That run's
   report is kept as `train-val-seed42-rc2-throttled.json`.
5. **Five seeds** (spec 9.6) on validation only: one featurisation of all positives plus a 25 % negative superset,
   each seed draws its own 5 %: PR-AUC 0.984-0.985, 0.34 false alerts for every seed, policy 6/8 to 10/12
   (`ml/reports/models/seeds-1.0.0-rc.2.json`).
6. **The gate is one run** (`telemetry_ml gate --confirm-test-scoring`): refuses without the flag, after 3 logged
   scorings, or when the candidate's report exists. It scores the test days with the artefact exactly as served:
   ML-01..10, 12 on seen services with 1,000-sample bootstrap intervals (incidents, and instances for the
   false-alert rate; "met, not statistically established" when the interval crosses the target), B2 and B2t on the
   same rows (ML-10, paired Wilcoxon on lead times), ML-11 on the 5 unseen services, LOFTO (7 folds, retrained
   without the scenario, calibrated and thresholded on validation without it). It writes
   `ml/reports/gate/gate-1.0.0-rc.2.json`, `model_card.md` and `evaluation_report.html` into the artefact and the
   result into the manifest (`gate`, `supervisorSignOff: null`).
7. **Aborted first gate run, disclosed.** On 2026-12-18 the first gate run was killed for low
   memory (Docker Desktop and another compose project were running next to it) before it printed or
   wrote any figure. No test result was seen, so nothing could be tuned on it; it is not logged as one of the 3
   scorings. The rerun ran with Docker Desktop shut down. A strict reader may count it as a scoring.

## Results of the gate (run `20261218T121202Z-gate-f78b90`, test scoring 1 of 3)

`ml/reports/gate/gate-1.0.0-rc.2.json`; the artefact's `model_card.md` and `evaluation_report.html`.
**All 11 must targets and both should targets met.** Test days 8-10, seen services:

| Target | Value | |
|--------|-------|-|
| ML-01 PR-AUC >= 0.90 | 0.978 | met |
| ML-02/03/04 precision / recall / F1 | 0.961 / 0.964 / 0.963 | met |
| ML-05 event FPR <= 0.25 % | 0.052 % | met |
| ML-06 balanced accuracy / MCC | 0.982 / 0.962 | met |
| ML-07 incident recall >= 90 % | 437 of 437 (100 %), all seven scenarios | met, established |
| ML-08 lead median >= 5 min, p10 >= 1 min | 9.9 min, 3.9 min | met, established |
| ML-09 false alerts <= 1.0 / 100 instance-days | **0** (0 in 900 instance-days) | met (see note) |
| ML-10 versus B2 | false alerts -100 % (B2: 40.8), recall 1.00 vs 0.85, median lead +6.3 min, Wilcoxon p 5e-62 | met |
| ML-11 unseen services F1 >= 0.80 | 0.942 (LOFTO mean F1 0.827, reported) | met |
| ML-12 ECE <= 0.05 | 0.0005 | met |
| ML-13 p99 <= 20 ms, <= 50 MB | 8.1 ms (quietest of 5 rounds; the others 9.0, 12.0, 13.6 and 14.3 ms), 0.32 MB | met |

Notes on reading these numbers:
- **ML-09 interval.** With zero false alerts the bootstrap interval is [0, 0], which overstates certainty. The
  honest bound is the rule of three: 0 events in 900 instance-days gives a 95 % upper bound of about 0.33 per
  100 instance-days, still below 1.0. On the five unseen services there was 1 false alert in 150
  instance-days (0.67 per 100, below 1.0, not a gate target).
- **B2t** (tuned static rule): recall 0.98, 18.2 false alerts; the model still removes all of them.
- **LOFTO** (each fault type unseen in training): F1 0.70 (S1, memory leak) to 0.86; S1 is the weakest: a model
  that never saw a slow leak catches 65 % of its events. Reported, no gate (spec 9.3).
- All numbers are on SIMULATED data; the public-dataset check (D2) is still open.

## Not done in week 13

- **D2 public datasets** (SMD, NAB): not downloaded yet (source, licence MIT and size to be checked first); the
  experiment follows after that.
- **VERIFIED status**: needs an independent reviewer's sign-off of the gate report and model card.
