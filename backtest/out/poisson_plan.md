# Fixed before any result was computed (24 Dec 2026)

Data: docs/historical/2021-2026.csv + data/E0_2627.csv. 2025/26: results feed windows, league mean, ELO, bands.
  No 2025/26 prediction is scored, and its odds are not read.
Tune = 2020/21-2023/24. Holdout = 2024/25 + 2026/27 to date (160 games). Holdout stage refuses to run without chosen.json.
"Earlier" = strictly before the match date. Windows are the last N earlier games, across seasons, as production does.
Current grid = production formula incl. 1dp rounding of averages, 1.1/0.9, 16x16, 6dp. Checked cell by cell against calculate_poisson.
Shrinkage s in 0,0.1..1: rate = (1-s)*window average (1dp) + s*league mean goals per team (production's league_avg).
Primary population: both teams have >=10 earlier games. Second line: every game production would price (>=1).
Exact-score and H/D/A log loss: natural log, probability floored at 1e-6; floor hits are counted.
CHOICE: lowest pooled exact-score log loss, tune, primary population. Three changes go to the holdout:
  A best window alone (s=0), B best shrinkage alone (N=10), C best pair.
BEATS (yes/no): holdout pooled mean loss lower than the current grid AND 95% paired bootstrap CI
  (10,000 resamples of match dates) entirely below zero. Anything else is NO. Exact-score is the deciding metric;
  3+ goals log loss and H/D/A log loss get their own yes/no.
ELO: production band model, chain and bands walk-forward from 2020/21. New teams: bottom-four average; returning teams keep
  the old rating (rebuild_elo.rebuild), except the 2026/27 promoted sides, which production reseeded.
  Comparison starts 2021/22 (2020/21 is ELO warm-up). Same games for every model.
Market: AvgH/D/A (pre-closing) de-vigged proportionally; AvgC* (closing) as a second line.
Returning team = in the league, absent >=1 season in the data, back. Slices in task 4 are descriptive only.
