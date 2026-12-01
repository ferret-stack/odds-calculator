"""
MW12 blog numbers: one Markdown file of model and observed figures per fixture.

Read-only. Reuses the production pricing functions rather than restating them:
  - band H/D/A  -> elo_calculator.calculate_fair_odds (as pipeline/run_pipeline.py)
  - Poisson     -> odds_calculator.OddsCalculator.calculate_poisson
calculate_poisson returns only the score grid, so the "model goals" figures are
the grid's marginal means (0-15 grid, 6dp cells), not a re-derived formula.

Prints only "written <path>". Run from the repo root with the venv:
    venv/bin/python tools/mw_post_numbers.py
"""

import contextlib
import io
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from elo_calculator import calculate_fair_odds  # noqa: E402
from odds_calculator import OddsCalculator  # noqa: E402

DATA = ROOT / 'data'
OUT = ROOT / 'docs' / 'posts' / 'mw12_numbers.md'

MW12_FIRST, MW12_LAST = '2026-11-27', '2026-11-29'
MW12_FIXTURES = 10
SEASON_START = '2026-07-01'
ARTIFACT_TEAMS = {'Season', 'Start'}

STATS = [  # (label, advanced_stats key, decimals)
    ('Shots', 'shots', 2),
    ('Shots on target', 'shots_on_target', 2),
    ('Corners', 'corners', 2),
    ('Possession', 'possession', 2),
    ('PL-site xG', 'xg', 2),
]

SRC_FIX = 'data/upcoming_fixtures.json'
SRC_ELO = 'data/current_elo.json'
SRC_MD = 'data/matches_data.json'
TAG_BAND = '[model: calculate_fair_odds | data/elo_bands.json + data/current_elo.json]'
TAG_POIS = '[model: calculate_poisson | data/matches_data.json + data/current_elo.json]'


def die(msg):
    sys.stderr.write(f'error: {msg}\n')
    sys.exit(2)


def obs(src):
    return f'[observed: {src}]'


def pct(p):
    return f'{p * 100:.1f}%'


def load(path):
    with open(path) as f:
        return json.load(f)


def elo_of(current_elo, team):
    v = current_elo.get(team)
    if v is None:
        die(f'no rating in {SRC_ELO} for {team!r}')
    return v['elo'] if isinstance(v, dict) else v


def grid_numbers(matrix):
    n = len(matrix)
    cells = [(matrix[i][j], i, j) for i in range(n) for j in range(n)]
    home_mean = sum(p * i for p, i, _ in cells)
    away_mean = sum(p * j for p, _, j in cells)
    home_win = sum(p for p, i, j in cells if i > j)
    draw = sum(p for p, i, j in cells if i == j)
    away_win = sum(p for p, i, j in cells if i < j)
    p_home0 = sum(matrix[0][j] for j in range(n))   # home scores 0
    p_away0 = sum(matrix[i][0] for i in range(n))   # away scores 0
    total_ge = {k: sum(p for p, i, j in cells if i + j >= k) for k in (2, 3, 4)}
    btts = 1 - p_home0 - p_away0 + matrix[0][0]
    # Stable sort on the grid order gives the stated tie-break.
    top = sorted(cells, key=lambda c: -c[0])[:3]
    return {
        'grid_mass': sum(p for p, _, _ in cells),
        'lam_h': home_mean, 'lam_a': away_mean,
        'H': home_win, 'D': draw, 'A': away_win,
        'ge': total_ge, 'btts': btts,
        'cs_home': p_away0, 'cs_away': p_home0,
        'top': top,
    }


def season_averages(matches, team):
    """Per-stat for/against averages over 2026/27 matches with that stat present."""
    acc = {key: {'for': [], 'against': []} for _, key, _ in STATS}
    for m in matches:
        if m.get('date', '') < SEASON_START:
            continue
        if m.get('home_team') in ARTIFACT_TEAMS or m.get('away_team') in ARTIFACT_TEAMS:
            continue
        if team == m.get('home_team'):
            us, them = 'home', 'away'
        elif team == m.get('away_team'):
            us, them = 'away', 'home'
        else:
            continue
        adv = m.get('advanced_stats') or {}
        for _, key, _ in STATS:
            f = (adv.get(us) or {}).get(key)
            a = (adv.get(them) or {}).get(key)
            if f is not None:
                acc[key]['for'].append(f)
            if a is not None:
                acc[key]['against'].append(a)
    return acc


def fmt_avg(values, dp):
    if not values:
        return 'n/a', 0
    return f'{sum(values) / len(values):.{dp}f}', len(values)


def fixture_block(fx, current_elo, elo_bands, calc, matches):
    home, away = fx['home_team'], fx['away_team']
    h_elo, a_elo = elo_of(current_elo, home), elo_of(current_elo, away)
    band = calculate_fair_odds(h_elo, a_elo, elo_bands)

    matrix = calc.calculate_poisson(home, away).get('matrix', [])
    if not matrix:
        die(f'calculate_poisson returned an empty grid for {home} v {away}')
    g = grid_numbers(matrix)

    L = []
    L.append(f'## {home} v {away}')
    L.append('')
    L.append(f'- Date: {fx["date"]} {obs(SRC_FIX)}')
    L.append(f'- Kick-off: {fx.get("time", "n/a")} (time zone not stated in file) {obs(SRC_FIX)}')
    L.append('')
    L.append('### ELO')
    L.append('')
    L.append(f'- {home}: {h_elo} {obs(SRC_ELO)}')
    L.append(f'- {away}: {a_elo} {obs(SRC_ELO)}')
    L.append(f'- Raw gap (home minus away): {h_elo - a_elo:+d} {obs(SRC_ELO)}')
    L.append('')
    L.append('### Band model (ELO band + venue)')
    L.append('')
    L.append(f'- Band: {band["meta"]["band"]} {TAG_BAND}')
    L.append(f'- Home: {pct(band["home_win"]["probability"])} {TAG_BAND}')
    L.append(f'- Draw: {pct(band["draw"]["probability"])} {TAG_BAND}')
    L.append(f'- Away: {pct(band["away_win"]["probability"])} {TAG_BAND}')
    L.append('')
    L.append('### Poisson model')
    L.append('')
    L.append(f'- Home: {pct(g["H"])} {TAG_POIS}')
    L.append(f'- Draw: {pct(g["D"])} {TAG_POIS}')
    L.append(f'- Away: {pct(g["A"])} {TAG_POIS}')
    L.append(f'- Model goals, {home} (grid mean): {g["lam_h"]:.2f} {TAG_POIS}')
    L.append(f'- Model goals, {away} (grid mean): {g["lam_a"]:.2f} {TAG_POIS}')
    L.append(f'- Total goals 2 or more: {pct(g["ge"][2])} {TAG_POIS}')
    L.append(f'- Total goals 3 or more: {pct(g["ge"][3])} {TAG_POIS}')
    L.append(f'- Total goals 4 or more: {pct(g["ge"][4])} {TAG_POIS}')
    L.append(f'- Both teams score: {pct(g["btts"])} {TAG_POIS}')
    L.append(f'- {home} clean sheet: {pct(g["cs_home"])} {TAG_POIS}')
    L.append(f'- {away} clean sheet: {pct(g["cs_away"])} {TAG_POIS}')
    L.append('- Most likely scores (home-away):')
    for p, i, j in g['top']:
        L.append(f'  - {i}-{j}: {pct(p)} {TAG_POIS}')
    L.append(f'- Grid mass (sanity check, should be ~100%): {pct(g["grid_mass"])} {TAG_POIS}')
    L.append('')
    L.append('### Season averages 2026/27 (per match)')
    L.append('')
    L.append('| Team | Stat | For | n | Against | n | Source |')
    L.append('|---|---|---|---|---|---|---|')
    for team in (home, away):
        acc = season_averages(matches, team)
        for label, key, dp in STATS:
            f, nf = fmt_avg(acc[key]['for'], dp)
            a, na = fmt_avg(acc[key]['against'], dp)
            L.append(f'| {team} | {label} | {f} | {nf} | {a} | {na} | {obs(SRC_MD)} |')
    L.append('')
    return L


def main():
    fixtures = load(DATA / 'upcoming_fixtures.json')
    mw12 = [f for f in fixtures if MW12_FIRST <= f.get('date', '') <= MW12_LAST]
    if len(fixtures) != MW12_FIXTURES or len(mw12) != MW12_FIXTURES:
        die(f'expected exactly {MW12_FIXTURES} fixtures dated {MW12_FIRST}..{MW12_LAST} '
            f'in {SRC_FIX}; found {len(mw12)} of {len(fixtures)}')
    mw12.sort(key=lambda f: (f['date'], f.get('time', ''), f['home_team']))

    current_elo = load(DATA / 'current_elo.json')
    elo_bands = load(DATA / 'elo_bands.json')
    matches = load(DATA / 'matches_data.json')

    # OddsCalculator prints load messages; keep stdout to the one result line.
    with contextlib.redirect_stdout(io.StringIO()):
        calc = OddsCalculator(data_dir=str(DATA))
        blocks = [fixture_block(f, current_elo, elo_bands, calc, matches) for f in mw12]

    lines = [
        '# MW12 numbers',
        '',
        'Generated by `tools/mw_post_numbers.py`. Read-only against production data.',
        '',
        '**Tags.** `[observed: file]` = read straight from that file. '
        '`[model: function | inputs]` = computed by that existing function. '
        '"Model goals" are the Poisson grid means from `calculate_poisson`; they are not xG. '
        'PL-site xG appears only in the season averages table.',
        '',
        '**Known data caveats (not fixed here):**',
        '',
        '- Leeds 4-1 Newcastle (14 Sep 2026) is in `data/E0_2627.csv` but missing from '
        '`data/matches_data.json` and `data/elo_history.json`. Both clubs\' ELO, Poisson '
        'inputs and season averages exclude it.',
        '- `data/matches_data.json` is not in date order, and `calculate_team_stats` takes '
        'each team\'s "last 10" from the end of the file. The Poisson window is therefore '
        'the last 10 by file order, not by date.',
        '- Kick-off times are as stored; the file does not state a time zone.',
        '',
    ]
    for b in blocks:
        lines.extend(b)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text('\n'.join(lines))
    print(f'written {OUT.relative_to(ROOT)}')


if __name__ == '__main__':
    main()
