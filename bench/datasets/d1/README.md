# Dataset D1 (spec 9.1)

Full fleet, 350 instances x 10 days, seed 42: training, validation and test data of the ML pipeline, and the
bulk-load data set of the analytics database. `manifest.json` is the committed record of what was generated
(generator version, configuration hash, row counts, label prevalence, SHA-256 of every file, spec 9.1). The data
files (about 1 GB of Parquet) are not in Git (spec 9.1: artefact store); regenerate them from the seed:

```powershell
cd simulator
.venv\Scripts\python -m fleet_sim generate --out data\d1 --start 2026-12-07 --days 10 --format parquet --name D1
```

The result must match `manifest.json` bit for bit (`datasetContentSha256`, every file's `sha256`). Checked on
2026-12-17: two generations gave identical hashes (spec D-06).

| Property | Value |
|---|---|
| Days | 2026-12-07 .. 2026-12-16 (UTC). A recent start keeps the rows inside the database's 90-day retention |
| Rows | 19,756,092 (20,160,000 samples minus about 2 % dropped samples, confounder B5) |
| Incidents | 1,652 (`incidents.jsonl`, schema `ground-truth-incident.1.0.json`) |
| Positive events (`label` = 1) | 237,903 = **1.20 %** (spec 9.1: about 1.5 %, range 1.0-2.0 %) |
| Excluded events (`label_excluded`) | 117,109 (2-min grace zones and 10-min recovery buffers, spec 9.2) |

Why 1.20 % and not 1.5 %: the incident schedule is a pure function of (seed, day). For these ten days it
implies 1.21 % positive samples; the ten days from 2026-01-01 imply 1.49 % (the simulator's prevalence test).
The value is inside the spec range, so D1 was kept as generated instead of picking a start date for a number.

Load into TimescaleDB (FR-ANA-05; the stack must run): `bench\scripts\bulk_load.py simulator\data\d1`
(add `--days 3` on a machine short of disk). Result of the rehearsal: `bench/results/d1-load-rehearsal/`.
