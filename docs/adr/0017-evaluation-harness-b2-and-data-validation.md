# ADR-0017: evaluation harness, baseline B2, data validation and EDA (week 8)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-17
- Context: week 8 of spec 16.2 (EDA report; harness running B2 on D1; gate G2: D1 validated, B0 and B2 exist).
  Spec 9.2, 9.3, 9.6, 13.3, 7.3.

## Decisions

1. **Two new Python packages.** `libs/telemetry-features` (shared by training and serving, spec 9.4 / ADR-010)
   starts with the **episode policy** of spec 7.3, because the evaluation harness and the detection service must
   open and close episodes identically: an online `EpisodeTracker` and a vectorised `episodes_offline`, kept equal
   by a parity test on 120 random series. `ml/pipeline` (`telemetry_ml`) holds validation, splits, baselines, the
   harness and the EDA. Its exact library versions are in `ml/pipeline/requirements.lock` (pip freeze), which the
   detection image will install too (spec 9.8: joblib pickles depend on versions).
2. **Splits (spec 9.3)** by day index: days 1-6 train, 7 validation, 8-10 test; a 30-minute purge before each
   boundary; an incident belongs to the split of its onset and its rows in a later split are dropped. Unseen
   services: 5 of 35 chosen with seed 42 (`auth-api`, `invoice-api`, `loyalty-api`, `profile-api`,
   `returns-api`), excluded from training and validation. Spec 9.3 says "5 of 35 services (30 instances)"; with 10
   instances per service it is 50 instances: a small inconsistency in the spec, noted for the supervisor.
3. **Harness (spec 9.6).** Event level without excluded rows and without the first 20 samples per instance
   (FR-DET-09 warm-up): PR-AUC, precision, recall, F1, FPR, balanced accuracy, MCC, accuracy with prevalence, ECE.
   Episode level: an incident is detected when an episode opens on an affected instance in [onset, failure)
   (self-healing: any overlapping episode); lead time = failure - open; a false alert is an episode that overlaps
   no incident window extended by the 10-minute recovery buffer. 1,000 bootstrap resamples over incidents.
   Requiring the episode to open after onset is stricter than "an alert opens before t_failure": an alert that was
   already open for another reason does not count as a detection.
4. **B2 episodes.** The B2 rule already demands 3 consecutive samples, so its episodes open on the first firing
   sample (policy 1 of 1) and close like every detector's after 8 quiet samples. Applying 3-of-5 on top would delay
   the baseline by about 30 s and bias the lead-time comparison (ML-10) against it.
5. **B2t** is tuned on the validation day by coordinate ascent over a fixed grid, maximising event-level F1. Its
   validation numbers are in-sample; the fair comparison is on the test days at the ML gate (week 13).
6. **Tracking**: file-based (`ml/tracking/runs.jsonl`, the FR-MLP-05 fallback): run ID, Git commit and dirty
   flag, dataset manifest hash, seeds, metrics, library versions. Every scoring of the test split is also written
   to `ml/tracking/test-scorings.jsonl`, so the "at most 3 scorings" rule of spec 9.3 can be checked. MLflow can
   replace it later (descoping order of spec 16.4 puts MLflow early).
7. **Validation** (`telemetry_ml validate`): a pandera schema per day file plus dataset checks, and a label QA that
   recomputes `label`, `label_excluded` and `incident_id` of every row from `incidents.jsonl`.
8. **EDA** is a reproducible script (`telemetry_ml eda`, Markdown + PNG in `ml/reports/eda/`), not a notebook, and
   reads only the training days. Its sentences that state numbers (correlations) are computed, not typed.
9. **Container security updates.** CI stage 4 failed on new HIGH CVEs with fixes (libc, openssl, passwd and the Go
   runtime in Ubuntu's `/usr/bin/pebble`). The images now apply all pending OS security upgrades at build time
   instead of one package at a time, and the Java images delete `pebble`, which they never run. Trade-off: an image
   built later can contain newer OS packages than one built today (the base-image tag stays pinned).

## Results (D1)

- Validation: 19,756,092 rows; 0 schema errors; 0 duplicate event IDs; times strictly increase per instance;
  **0 label mismatches** in every row; prevalence 1.20 %; every incident that is not self-healing has positive rows.
- Validation day, 30 seen services (1,657,868 rows, 138 incidents):

  | Detector | Event F1 | Incident recall | Median lead time | False alerts / 100 instance-days |
  |---|---|---|---|---|
  | B2 (spec thresholds) | 0.574 | 85.5 % | 221 s | 14.0 |
  | B2t (tuned on this day: CPU 98 %, memory 0.75, p95 250 ms, errors 1 %) | 0.813 | 97.8 % | 506 s | 11.2 |

  B2t is strong on this synthetic data. That is a threat to validity of the kind R-02 predicts (synthetic faults
  may be easier than real ones), and it raises the bar for ML-10. S7 is rare in D1 (37 of 1,652 incidents, none
  evaluated on the validation day), so per-scenario numbers for S7 will be noisy.
- Public datasets D2: SMD and NAB are both MIT-licensed at their current upstream commits
  (`docs/datasets/public-datasets.md`).

## Not done by Claude

Thesis chapters 1-2 (spec 16.2 week 8) are Leith's own writing; these reports are inputs for them.
