# ADR-0018: feature set v1, candidate models, calibration, threshold and leakage audit (weeks 9-10)

- Status: accepted. Claude's recommendations under Leith's rule "do your recommendations always" (2026-11-05).
- Date: 2026-12-17
- Context: weeks 9-10 of spec 16.2 (feature library with parity tests; LR and IF; RF and HGB; hyper-parameter
  search; calibration; threshold selection; leakage audit). Spec 9.3, 9.4, 9.5, 9.7 (ML-13), 9.8, FR-MLP-01..03, 05.

## Decisions

1. **Feature set v1 lives once** in `libs/telemetry-features/features.py` (FR-MLP-02). One function, `compute`,
   turns right-aligned windows of the 12 raw metrics into the 62 features of spec 9.4. Training builds the windows
   with a sliding view over each instance's series (`featurise_series`); serving builds one window per sample
   (`window_from_samples`, `stack` for micro-batches). Choices the spec leaves open: the 12th instantaneous
   feature is log1p(rx + tx) (the "network total" of the key metrics); rates use log1p; the slope is OLS per
   minute over the samples present; first differences are 0 for the first sample; standard deviations use
   ddof 0; missing older samples are NaN and ignored. Unknown services use the fleet-wide hour-of-day row of the
   baseline table, whose standard deviation has a floor of 1e-3.
2. **Tests**: offline = online for every sample of a 150-sample series; micro-batch = single; perturbing the future
   never changes the past (spec 9.3 causality); windows continue across a file boundary; hand-computed values; and
   a committed golden file (`golden-features-v1.json`) that the detection service will also check in week 11.
   Planted bugs caught: a 59-sample serving window, a 21-sample short window.
3. **Training data**: features are computed on every instance's full series day by day with the previous day's
   tail as history; split membership is applied after. All positive training rows and 5 % of the negatives are
   kept (619,171 rows, 123,129 positive), because the full training split (about 10 M rows x 62 features) does not
   fit beside the data in 16 GB. Class weights ("balanced") handle the imbalance, never oversampling (spec 9.5);
   probabilities are then calibrated on the full validation day, which removes the effect of the sampling.
4. **Candidates (spec 9.5)**: Isolation Forest (baseline, fitted on normal rows only), class-weighted Logistic
   Regression, Random Forest, HistGradientBoosting, each a `Pipeline(StandardScaler, estimator)`. Optuna TPE
   (seed 42; 4 / 8 / 5 / 10 trials) maximises mean PR-AUC over expanding-window blocked folds (fit days 1-2, score
   3-4; fit days 1-4, score 5-6) with a 30-minute purge gap before each scored block. For speed the search uses a
   fixed 30 % of the training rows; the chosen parameters are refitted on all of them. Logistic Regression is
   searched over `alpha` (= 1/C; scikit-learn 1.10 deprecates C).
5. **Calibration and threshold**: isotonic regression on the validation day (`CalibratedClassifierCV` over a
   `FrozenEstimator`: the artefact stays one scikit-learn estimator); threshold = highest recall with precision
   >= 0.90 on the validation day. Both are fitted on the validation day as the spec says, so validation metrics
   are in-sample for them: the honest numbers come from the single test scoring at the ML gate (week 13).
6. **Selection**: highest validation PR-AUC among supervised candidates within the ML-13 budget (p99 <= 20 ms per
   64-row batch, artefact <= 50 MB); candidates within 0.005 PR-AUC are tied and the simpler one wins
   (LR < HGB < RF). Latency is measured with ONE thread (n_jobs = 1 and OpenMP/BLAS limited by threadpoolctl):
   the first D1 run measured with the default thread pool, where starting the pool for 64 rows cost more than
   the model (HGB p50 29 ms instead of about 1 ms), and so chose LR for the wrong reason; its artefact was deleted
   before being committed and the run stays in `ml/tracking/runs.jsonl`. The detection service will score with one
   thread per worker for the same reason (week 11). This machine is not the 2-vCPU reference host: the numbers
   are a rehearsal.
7. **Registry (spec 9.8, FR-MLP-05 fallback)**: `ml/registry/telemetry-anomaly/<semver>/` with `pipeline.joblib`,
   `baseline_table.parquet` and `manifest.json` (status STAGED, feature-set version, ordered feature names,
   threshold, library versions, dataset manifest hash, commit, seeds, validation metrics, serving cost, SHA-256
   of each file). A version is immutable (packaging refuses an existing one). Binaries stay out of Git
   (`*.joblib`, `*.parquet`), `manifest.json` is committed; `telemetry_ml train --version X` rebuilds them
   exactly from D1. `model_card.md` and `evaluation_report.html` follow at the ML gate (FR-MLP-04, week 13).
8. **Leakage audit** (`telemetry_ml/leakage.py`, in every training report): no truth column among the features;
   the last training row is at least the purge gap before the validation day; no validation row belongs to an
   incident owned by training; unseen services absent from training, validation and the baseline table; the
   causality check repeated on a real instance; every feature alone on the validation day (ROC AUC > 0.995 names
   a suspect: none; the best is the latency z-score, 0.958); and a model trained on shuffled labels must stay far
   below the real ones (PR-AUC 0.050 against a bound of 0.256; not exactly the prevalence because anomalous rows
   are outliers in many directions). Planted bugs caught: threshold by precision, no purge gap, the complex model
   winning a tie.

## Results on the validation day (D1, seed 42; 1,657,868 rows, 138 incidents; in-sample for calibration and threshold)

| Model | PR-AUC | Precision | Recall | F1 | FPR | MCC | Incident recall | Lead time median / p10 | False alerts / 100 inst-days | Serving p99 (64 rows, 1 thread) / size |
|---|---|---|---|---|---|---|---|---|---|---|
| Isolation Forest (baseline) | 0.482 | 0.927 | 0.009 | 0.018 | 0.001 % | 0.092 | 0.7 % | 2.0 / 2.0 min | 0.3 | not packaged |
| Logistic Regression | 0.975 | 0.915 | 0.961 | 0.937 | 0.068 % | 0.937 | 100 % | 12.7 / 5.0 min | 15.7 | 3.2 ms / 5 kB |
| Random Forest | 0.983 | 0.936 | 0.976 | 0.955 | 0.051 % | 0.955 | 100 % | 12.7 / 5.1 min | 7.2 | **109 ms** / 19.6 MB (over ML-13) |
| **HistGradientBoosting (selected)** | **0.984** | 0.907 | 0.977 | 0.941 | 0.077 % | 0.941 | 100 % | 13.0 / 5.1 min | 19.1 | 8.0 ms / 0.75 MB |
| B2 / B2t (ADR-0017, for comparison) | - | - | - | 0.574 / 0.813 | - | - | 85.5 / 97.8 % | 3.7 / 8.4 min (median) | 14.0 / 11.2 | - |

Isolation Forest, fitted on normal data only, finds almost nothing at the precision floor: S1-S7 move metrics
within ranges that also occur normally (confounders B1-B3), which only labels can tell apart. Random Forest has
the fewest false alerts but is five times over the latency budget with 200 deep trees; HGB is selected and
registered as `1.0.0-rc.1` (STAGED).

Reading: the supervised models separate the classes well at event level, and every incident is detected well
before its failure (median lead time about 13 minutes). The weak point is false alerts after the episode logic:
ML-09 asks for at most 1.0 per 100 instance-days and the candidates make 7-19, about as many as B2 (14.0). The
false positives at event level are rare (FPR 0.05-0.08 %), but 3 of 5 positive predictions are enough to open
an episode. This is the main target of the improvement cycle allowed at the ML gate (spec 9.7), together with the
honest test-set numbers; nothing is tuned on the test set before then.

## Consequences

- `telemetry_ml train` is the one-command pipeline of FR-MLP-01 up to packaging; the gate (test scoring, five
  seeds, model card, report) is week 13. A full run takes about 20 minutes on this machine.
- `ml/pipeline` tests now include an end-to-end training run on a 4-day tiny dataset (about 2.5 minutes).
- Open for the ML gate: ML-09 false alerts; the five-seed variability; unseen services and LOFTO.
