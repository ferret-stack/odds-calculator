"""
Full rebuild of the ELO chain.

Recomputes every match's pre-match ratings, ELO difference, band and winner
label from scratch, chronologically, and rewrites the derived JSON files.

Why a full rebuild rather than an incremental patch: the stored ratings were
produced by a pipeline whose repair path (update_elo_ratings) had become a
permanent no-op, so the corruption is spread across the whole file and cannot
be localised. Replaying the chain from the results -- which were never in
doubt -- is the only way to get an internally consistent set of ratings.

Scale: every team starts at SEED_ELO (1784), not 1500. The ELO update is
translation-invariant, so seeding at 1500 + 284 reproduces the raw chain
shifted by exactly the cosmetic offset. The offset therefore stays a single
named constant instead of being implicit in whatever was last written to
current_elo.json.

Run:  python3 tools/rebuild_elo.py [--data DIR] [--out DIR] [--dry-run]
"""

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from elo_calculator import (
    ELOCalculator,
    SEED_ELO,
    chain_order,
    classify_winner,
    elo_band,
    calculate_elo_bands,
    calculate_home_advantage_multipliers,
)

# Promoted into PROMOTED_SEASON. Seeded deliberately, NOT defaulted: all three
# start that season at the bottom-four average of the one before, replacing any
# stale rating from an earlier spell. Names are as stored in matches_data.json.
PROMOTED_SEASON = '2026-27'
PROMOTED_TEAMS = ['Hull City', 'Coventry City', 'Ipswich']

SEASON_START_MONTH = 8  # August


def season_of(date_str):
    """Season label for a date, e.g. '2025-26'. Season runs Aug -> May."""
    year, month = int(date_str[:4]), int(date_str[5:7])
    start = year if month >= SEASON_START_MONTH else year - 1
    return f'{start}-{str(start + 1)[2:]}'


def league_table(matches):
    """Points table for a set of matches, best first."""
    table = defaultdict(lambda: dict(P=0, W=0, D=0, L=0, GF=0, GA=0, Pts=0))
    for m in matches:
        pairs = ((m['home_team'], m['home_goals'], m['away_goals']),
                 (m['away_team'], m['away_goals'], m['home_goals']))
        for team, gf, ga in pairs:
            row = table[team]
            row['P'] += 1
            row['GF'] += gf
            row['GA'] += ga
            if gf > ga:
                row['W'] += 1
                row['Pts'] += 3
            elif gf == ga:
                row['D'] += 1
                row['Pts'] += 1
            else:
                row['L'] += 1
    return sorted(table.items(),
                  key=lambda kv: (-kv[1]['Pts'],
                                  -(kv[1]['GF'] - kv[1]['GA']),
                                  -kv[1]['GF']))


def bottom_four(matches, season):
    """The four lowest finishers of a given season."""
    season_matches = [m for m in matches if season_of(m['date']) == season]
    if not season_matches:
        return []
    return [team for team, _ in league_table(season_matches)[-4:]]


def bottom_four_average(matches, season, ratings):
    """
    Average rating of a season's bottom four, on the displayed scale.

    This is the locked seeding rule for promoted teams: they perform like
    bottom-of-table sides, not average ones. It is a deliberate modelling
    decision with its own code path -- it deliberately does NOT reuse the
    generic fallback, so a seed can never be confused with a default that
    quietly fired.
    """
    teams = bottom_four(matches, season)
    values = [ratings[t] for t in teams if t in ratings]
    if not values:
        return None, teams
    return round(sum(values) / len(values)), teams


def rebuild(matches, verbose=True):
    """
    Replay the full chain chronologically, stamping pre-match state.

    Returns (calc, seeding_log).
    """
    # Ordered by date then home team -- see elo_calculator.chain_order. The ELO
    # chain is order-dependent: replaying a match out of sequence applies its
    # update against the wrong prior ratings. Records with no score (an
    # unplayed fixture, or the "Season v Start" scrape artefact) are left alone.
    ordered = sorted((m for m in matches if 'home_goals' in m), key=chain_order)
    calc = ELOCalculator(k_factor=20, home_advantage=100, use_mov=True,
                         default_elo=SEED_ELO)

    first_season = season_of(ordered[0]['date'])
    seeding_log = []
    promoted_done = False

    def seed_promoted():
        prev = f'{int(PROMOTED_SEASON[:4]) - 1}-{PROMOTED_SEASON[2:4]}'
        avg, bottom = bottom_four_average(ordered, prev, calc.current_elo)
        if avg is None:
            return
        for team in PROMOTED_TEAMS:
            stale = calc.current_elo.get(team)
            calc.current_elo[team] = avg
            calc.seeded_teams[team] = avg
            seeding_log.append((team, PROMOTED_SEASON, avg,
                                f'bottom-4 of {prev}: {", ".join(bottom)}'
                                + (f'; replaces stale {stale}' if stale else '')))

    for match in ordered:
        season = season_of(match['date'])

        # Once, before the first game of the season. Doing it after the replay
        # would wipe everything the promoted clubs have earned since.
        if season >= PROMOTED_SEASON and not promoted_done:
            seed_promoted()
            promoted_done = True

        # A team appearing for the first time after the opening season is a
        # promotion. Seed it by the same locked rule used for the upcoming
        # season's promoted sides -- the bottom-four average of the season
        # just gone -- rather than dropping it on league average, which would
        # be the same mistake in a different place.
        for team in (match['home_team'], match['away_team']):
            if team in calc.current_elo:
                continue
            if season == first_season:
                calc.seed_team(team, SEED_ELO)
                seeding_log.append((team, season, SEED_ELO, 'opening-season baseline'))
                continue
            prev = f'{int(season[:4]) - 1}-{season[:4][2:]}'
            avg, teams = bottom_four_average(ordered, prev, calc.current_elo)
            if avg is None:
                avg = SEED_ELO
                note = 'no prior season in data; baseline'
            else:
                note = f'bottom-4 of {prev}: {", ".join(teams)}'
            calc.seed_team(team, avg)
            seeding_log.append((team, season, avg, note))

        result = calc.process_match(
            home_team=match['home_team'],
            away_team=match['away_team'],
            home_goals=match['home_goals'],
            away_goals=match['away_goals'],
            match_date=match['date'],
        )

        # Pre-match state is what the fixture was gradeable on before kickoff.
        match['home_elo'] = result['pre_home']
        match['away_elo'] = result['pre_away']
        match['elo_diff'] = abs(result['pre_home'] - result['pre_away'])
        match['elo_band'] = elo_band(match['elo_diff'])
        match['winner'] = classify_winner(
            match['home_goals'], match['away_goals'],
            match['home_elo'], match['away_elo'])
        match['elo_processed'] = True

    # Pre-season: no game of PROMOTED_SEASON yet, but its fixtures need pricing.
    if not promoted_done:
        seed_promoted()

    return calc, seeding_log


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--data', default='data')
    ap.add_argument('--out', default=None, help='defaults to --data (in place)')
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()

    data_dir = Path(args.data)
    out_dir = Path(args.out or args.data)
    out_dir.mkdir(parents=True, exist_ok=True)

    with open(data_dir / 'matches_data.json') as f:
        matches = json.load(f)

    print(f'Loaded {len(matches)} matches from {data_dir}')

    calc, seeding_log = rebuild(matches)
    played = sum('home_goals' in m for m in matches)
    print(f'  rebuilt {played} matches across {len(calc.current_elo)} teams')

    print('\nSeeding decisions taken during the rebuild:')
    for team, season, value, note in seeding_log:
        print(f'  {team:<16s} {season}  ->  {value}   ({note})')

    if args.dry_run:
        print('\n[dry run] nothing written')
        return

    # Write out
    with open(out_dir / 'matches_data.json', 'w') as f:
        json.dump(matches, f, indent=2)

    rankings = calc.get_rankings()
    with open(out_dir / 'current_elo.json', 'w') as f:
        json.dump({t: {'elo': e, 'rank': r} for t, e, r in rankings}, f, indent=2)

    with open(out_dir / 'elo_history.json', 'w') as f:
        json.dump(calc.export_elo_history(), f, indent=2)

    with open(out_dir / 'venue_adjustment.json', 'w') as f:
        json.dump(calculate_home_advantage_multipliers(matches), f, indent=2)

    with open(out_dir / 'elo_bands.json', 'w') as f:
        json.dump(calculate_elo_bands(matches), f, indent=2)

    print(f'\nWrote matches_data.json, current_elo.json, elo_history.json, '
          f'elo_bands.json, venue_adjustment.json to {out_dir}/')


if __name__ == '__main__':
    main()
