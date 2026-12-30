"""
Add the missing games to matches_data.json, drop repeats, correct dates.

One-off repair of the faults listed in backtest/NOTES.md section 12 (branch
lower-leagues-data): 81 missing games, 15 duplicates, 20 day/month swaps. Safe
to re-run: a clean file comes out unchanged.

The CSVs in docs/historical/ and data/E0_2627.csv are the reference. Only their
date, team, score, card and referee columns are read, never the odds.

  * Missing: scores and cards from the CSV; xG, possession and referee stay
    null (the CSVs give referees as "M Oliver"). Three games fill the only gaps
    in the scraped ID ranges and get those IDs. The rest were never given one
    and are labelled 900001 up, below the scraped range so that the scraper's
    "highest ID + 1" is unaffected. The ELO chain does not use the ID.
  * Duplicate: the lower ID stays, with whichever referee matches the CSV.
  * Dates: set to the CSV's.

Records are written in chain order, because calculate_team_stats() takes the
"last 10" from the end of the file. Run tools/rebuild_elo.py afterwards.

    python3 tools/repair_matches_data.py [--data DIR] [--dry-run]
"""

import argparse
import csv
import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from elo_calculator import chain_order  # noqa: E402
from tools.check_matches import CSV_NAMES, HISTORICAL  # noqa: E402
from tools.rebuild_elo import season_of  # noqa: E402

REAL_IDS = {
    ('2025-26', 'Sunderland', 'Everton'): 2561992,
    ('2025-26', 'Man City', 'Crystal Palace'): 2562201,
    ('2026-27', 'Leeds', 'Newcastle'): 2645230,
}
FIRST_LABEL_ID = 900001


def load_games(paths):
    games = {}
    for path in paths:
        with open(path, encoding='utf-8-sig', newline='') as f:
            for r in csv.DictReader(f):
                if not r.get('HomeTeam') or not r.get('FTHG'):
                    continue
                d, m, y = r['Date'].split('/')
                home, away = (CSV_NAMES.get(r[c], r[c]) for c in ('HomeTeam', 'AwayTeam'))
                day = f'{y}-{m}-{d}'
                games[season_of(day), home, away] = {
                    'date': day, 'home_team': home, 'away_team': away,
                    'home_goals': int(r['FTHG']), 'away_goals': int(r['FTAG']),
                    'referee': r['Referee'],
                    **{k: int(r[c]) for k, c in (('home_yellow', 'HY'), ('away_yellow', 'AY'),
                                                 ('home_red', 'HR'), ('away_red', 'AR'))}}
    return games


def find_key(match, games):
    """The CSV game a record is: same date, day/month swapped, or 3 days out."""
    d = match['date']
    swapped = f'{d[:5]}{d[8:]}-{d[5:7]}'
    pair = [k for k in games if k[1:] == (match['home_team'], match['away_team'])]

    def days_out(k):
        return abs((date.fromisoformat(games[k]['date']) - date.fromisoformat(d)).days)
    for test in (lambda k: games[k]['date'] == d, lambda k: games[k]['date'] == swapped,
                 lambda k: days_out(k) <= 3):
        hit = [k for k in pair if test(k)]
        if hit:
            return hit[0]
    raise SystemExit(f"match {match['match_id']} ({d} {match['home_team']} v "
                     f"{match['away_team']}) is in no CSV; nothing written")


def new_record(game, match_id):
    hg, ag = game['home_goals'], game['away_goals']
    home_pts = game['home_yellow'] * 10 + game['home_red'] * 25
    away_pts = game['away_yellow'] * 10 + game['away_red'] * 25
    return {
        'match_id': match_id,
        'date': game['date'],
        'home_team': game['home_team'],
        'away_team': game['away_team'],
        'home_goals': hg,
        'away_goals': ag,
        # Filled in by tools/rebuild_elo.py
        'home_elo': None, 'away_elo': None, 'elo_diff': None, 'elo_band': None,
        'referee': None,
        'home_yellow': game['home_yellow'],
        'away_yellow': game['away_yellow'],
        'home_red': game['home_red'],
        'away_red': game['away_red'],
        'home_booking_points': home_pts,
        'away_booking_points': away_pts,
        'total_booking_points': home_pts + away_pts,
        'stats_scraped': False,
        'advanced_stats': None,
        'winner': None,
        **{f'over_{n}5': hg + ag > n + 0.5 for n in range(5)},
        'btts': hg > 0 and ag > 0,
        'source': 'football-data.co.uk',
    }


def same_referee(full, initials):
    """'Michael Oliver' is 'M Oliver'."""
    return bool(full) and (full[0], full.split()[-1]) == (initials[0], initials.split()[-1])


def repair(matches, games):
    """Returns (repaired matches, log lines, counts)."""
    log, kept, out = [], {}, []
    counts = {'missing': 0, 'duplicate': 0, 'date': 0, 'referee': 0}
    for m in sorted(matches, key=lambda x: x['match_id']):
        if 'home_goals' not in m:
            out.append(m)
            continue
        key = find_key(m, games)
        g = games[key]
        if (m['home_goals'], m['away_goals']) != (g['home_goals'], g['away_goals']):
            raise SystemExit(f"match {m['match_id']}: score disagrees with the CSV; nothing written")
        if key in kept:
            first = kept[key]
            counts['duplicate'] += 1
            log.append(f"duplicate {m['match_id']} removed, repeats {first['match_id']}: {key}")
            if not same_referee(first['referee'], g['referee']) and same_referee(m['referee'], g['referee']):
                counts['referee'] += 1
                log.append(f"  referee {first['referee']} -> {m['referee']}")
                first['referee'] = m['referee']
            continue
        if m['date'] != g['date']:
            counts['date'] += 1
            log.append(f"date {m['match_id']}: {m['date']} -> {g['date']} {key}")
            m['date'] = g['date']
        kept[key] = m
        out.append(m)

    used = {m['match_id'] for m in out}
    label = FIRST_LABEL_ID
    for key in sorted(set(games) - set(kept), key=lambda k: chain_order(games[k])):
        match_id = REAL_IDS.get(key)
        if match_id is None:
            while label in used:
                label += 1
            match_id = label
        if match_id in used:
            raise SystemExit(f'ID {match_id} is already taken; nothing written')
        used.add(match_id)
        out.append(new_record(games[key], match_id))
        counts['missing'] += 1
        log.append(f"added {match_id}: {games[key]['date']} {key}")
    return sorted(out, key=chain_order), log, counts


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    ap.add_argument('--data', default='data')
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()
    path = Path(args.data) / 'matches_data.json'
    paths = sorted(HISTORICAL.glob('20??.csv')) + [Path(args.data) / 'E0_2627.csv']
    repaired, log, counts = repair(json.loads(path.read_text()), load_games(paths))
    print('\n'.join(log))
    print(f'\n{counts}  ->  {len(repaired)} records')
    if args.dry_run:
        print('[dry run] nothing written')
        return
    path.write_text(json.dumps(repaired, indent=2))
    print(f'Wrote {path}. Now run tools/rebuild_elo.py.')


if __name__ == '__main__':
    main()
