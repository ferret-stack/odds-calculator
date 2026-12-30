"""
Fail loudly if data/matches_data.json is missing, repeating or misdating games.

Errors (exit code 1):
  * a finished season without exactly 380 unique games
  * the same fixture stored twice in a season, or a match_id used twice
  * a played game in the football-data CSVs that is not in the file, or a
    stored game whose score or date disagrees with them
  * a gap in the current season's match IDs that the CSV cannot explain. The
    scraper only ever moves forward, so a game it fails on is never retried;
    that is how Leeds v Newcastle (2026-09-14) went missing.

The dates matter because the ELO chain runs in date order. Only the date, team
and score columns of the CSVs are read, never the odds.

Runs at the end of odds_calculator.py and in the test suite. By hand:

    python3 tools/check_matches.py [--data DIR]
"""

import argparse
import csv
import json
import sys
from collections import Counter
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tools.rebuild_elo import season_of  # noqa: E402

HISTORICAL = Path(__file__).resolve().parent.parent / 'docs' / 'historical'
GAMES_PER_SEASON = 380

# football-data spelling -> ours, where they differ. A newly promoted club
# missing from here shows up as a missing game, not a silent pass.
CSV_NAMES = {
    'Man United': 'Man Utd', 'Tottenham': 'Spurs', 'Hull': 'Hull City',
    'Coventry': 'Coventry City', 'Sheffield United': 'Sheffield Utd',
}


def read_csv_games(path):
    """{(season, home, away): (date, home_goals, away_goals)} for played games."""
    games = {}
    with open(path, encoding='utf-8-sig', newline='') as f:
        for r in csv.DictReader(f):
            if not r.get('HomeTeam') or not r.get('FTHG'):
                continue
            d, m, y = r['Date'].split('/')
            day = f'{y if len(y) == 4 else "20" + y}-{m}-{d}'
            home, away = (CSV_NAMES.get(r[c], r[c]) for c in ('HomeTeam', 'AwayTeam'))
            games[season_of(day), home, away] = (day, int(r['FTHG']), int(r['FTAG']))
    return games


def load_reference(data_dir, historical=HISTORICAL):
    """Every CSV game: the six finished seasons plus data/E0_*.csv."""
    games = {}
    for path in sorted(Path(historical).glob('20??.csv')) + sorted(Path(data_dir).glob('E0_*.csv')):
        games.update(read_csv_games(path))
    return games


def check(matches, reference, today=None):
    """Returns (errors, warnings), each a list of strings."""
    today = today or date.today().isoformat()
    errors, warnings = [], []
    played = [m for m in matches if 'home_goals' in m and 'away_goals' in m]
    if not played:
        return ['no played games in the file'], []

    for mid, n in Counter(m['match_id'] for m in matches).items():
        if n > 1:
            errors.append(f'match_id {mid} is used {n} times')

    stored = {}
    for m in played:
        key = (season_of(m['date']), m['home_team'], m['away_team'])
        if key in stored:
            errors.append(f'{key[0]}: {key[1]} v {key[2]} is stored twice '
                          f"(IDs {stored[key]['match_id']} and {m['match_id']})")
        else:
            stored[key] = m

    in_file = Counter(k[0] for k in stored)
    in_csv = Counter(k[0] for k in reference)
    current = max(in_file)
    for season in sorted(set(in_file) | set(in_csv)):
        finished = (season < current or in_csv[season] >= GAMES_PER_SEASON
                    or today >= f'{int(season[:4]) + 1}-07-01')
        if finished and in_file[season] != GAMES_PER_SEASON:
            errors.append(f'{season} is finished but has {in_file[season]} unique '
                          f'games, not {GAMES_PER_SEASON}')

    missing_now = False
    for key, (day, hg, ag) in sorted(reference.items(), key=lambda kv: kv[1][0]):
        name = f'{key[0]}: {key[1]} {hg}-{ag} {key[2]} ({day})'
        m = stored.get(key)
        if m is None:
            missing_now = missing_now or key[0] == current
            errors.append(f'{name} was played but is not in the file')
            continue
        if (m['home_goals'], m['away_goals']) != (hg, ag):
            errors.append(f"{name} is stored as {m['home_goals']}-{m['away_goals']}")
        if m['date'] != day:
            errors.append(f"{name} is stored with date {m['date']}")

    # Current season: does the CSV reach as far as the file does?
    latest = max(m['date'] for m in played)
    csv_latest = max((v[0] for k, v in reference.items() if k[0] == current), default='')
    unseen = [k for k in stored if k[0] == current and k not in reference]
    csv_is_current = csv_latest >= latest and not unseen
    if not csv_is_current:
        warnings.append(f'the {current} CSV stops at {csv_latest or "nothing"} but the file '
                        f'has games to {latest}; download the new CSV and run this again')

    ids = {m['match_id'] for m in matches if season_of(m['date']) == current}
    gaps = sorted(set(range(min(ids), max(ids) + 1)) - ids) if ids else []
    if gaps:
        text = f'{current}: no record for match ID(s) {", ".join(map(str, gaps[:10]))}'
        if len(gaps) > 10:
            text += f' and {len(gaps) - 10} more'
        if missing_now:
            warnings.append(text + ' (see the missing games below)')
        elif csv_is_current:
            warnings.append(text + ' (every played game is present, so probably postponed)')
        else:
            errors.append(text + '; the scraper failed on it and will not retry')
    return errors, warnings


def run_check(data_dir='data'):
    """Print the outcome. True if nothing is wrong."""
    matches = json.loads((Path(data_dir) / 'matches_data.json').read_text())
    errors, warnings = check(matches, load_reference(data_dir))
    for w in warnings:
        print(f'  ! {w}')
    if errors:
        print('\n' + '!' * 68)
        print(f'MATCH DATA CHECK FAILED: {len(errors)} problem(s) in matches_data.json')
        print('!' * 68)
        for e in errors:
            print(f'  ✗ {e}')
        print('\nRatings built on this file are wrong until it is fixed. Correct it, '
              'then run tools/rebuild_elo.py.')
        return False
    print('  ✓ match data check passed')
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--data', default='data')
    sys.exit(0 if run_check(ap.parse_args().data) else 1)


if __name__ == '__main__':
    main()
