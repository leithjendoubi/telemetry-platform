# Public datasets D2: licence check (spec 9.1, week 8)

Checked 2026-12-17 by reading each official repository's licence file through the GitHub API
(`gh api repos/<owner>/<repo>/license`), not from secondary sources.

| Dataset | Source | Licence file | Licence | Use in this project |
|---|---|---|---|---|
| Server Machine Dataset (SMD) | https://github.com/NetManAIOps/OmniAnomaly, folder `ServerMachineDataset` | `LICENSE` | MIT (copyright 2021 NetManAIOps-OmniAnomaly) | External validity of the detector families (E-05), not the production model |
| Numenta Anomaly Benchmark (NAB), subset | https://github.com/numenta/NAB, folder `data` | `LICENSE.txt` | MIT (copyright 2014-2024 Numenta Inc.) | Same |

Notes and limits:

- Neither repository has separate terms for the data, so the repository licence is read as covering the
  bundled data files. MIT allows research use and redistribution with the copyright notice kept.
- Older NAB forks list AGPL-3.0; the current upstream file is MIT. The version used must be pinned by commit
  when D2 is downloaded (week 13), and the licence re-checked at that commit.
- The data files are not committed to this repository (spec 9.1: artefact store); a download script with
  pinned commit and SHA-256 values comes with the D2 experiments.
- This is a technical check, not legal advice: the licences need a proper check before any commercial use.
