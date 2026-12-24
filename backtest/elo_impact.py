"""
Do the matches_data.json faults change current_elo.json or elo_bands.json?
Read-only: replays production's ELO chain with each fault corrected and prints
the difference. Changes nothing. (NOTES.md section 12)

Baseline = the stored records in match_id order, as production runs them,
with the 2026/27 promoted clubs seeded from data up to 2026-05-19, which is
when the live seed was taken. It must reproduce current_elo.json exactly.
"""
import itertools
from matches_data_audit import *
from elo_calculator import *
from tools.rebuild_elo import PROMOTED_TEAMS

SEED_CUTOFF = '2026-05-19'      # last match in the file when the promoted seed was set
D = LIVE / 'data'
ship = {t: v['elo'] for t, v in json.load(open(D / 'current_elo.json')).items()}
bands0 = json.load(open(D / 'elo_bands.json'))
stored = json.load(open(D / 'matches_data.json'))
recs, missing, G = match_records()


def row(g, **kw):
    n = g['hg'] + g['ag']
    return dict(home_team=g['h'], away_team=g['a'], home_goals=g['hg'], away_goals=g['ag'], y=g['y'],
                date=g['date'], tk=(g['date'], g['time'], g['h']), btts=g['hg'] > 0 and g['ag'] > 0,
                **{f'over_{k}5': n > k + .5 for k in range(5)}, **kw)


def chain(rows, cutoff=SEED_CUTOFF):
    c = ELOCalculator(k_factor=20, home_advantage=100, use_mov=True, default_elo=SEED_ELO)
    out, seed = [], None

    def bottom4(y, upto='9999'):
        t = [t for t, _ in league_table([r for r in rows if r['y'] == y and r['date'] <= upto])[-4:]]
        return round(sum(c.current_elo[x] for x in t) / 4)
    for r in rows:
        if seed is None and r['y'] >= SEALED and (r['date'] > cutoff or r['y'] > SEALED):
            seed = bottom4(SEALED, cutoff)
        if r['y'] == 2027 and not any(q['y'] == 2027 for q in out[-1:]):
            for t in PROMOTED_TEAMS:
                c.current_elo['Ipswich' if t == 'Ipswich Town' else t] = seed
        for t in (r['home_team'], r['away_team']):
            if t not in c.current_elo:
                c.current_elo[t] = SEED_ELO if r['y'] == 2021 else bottom4(r['y'] - 1)
        p = c.process_match(r['home_team'], r['away_team'], r['home_goals'], r['away_goals'], r['date'], update_history=False)
        gap = abs(p['pre_home'] - p['pre_away'])
        out.append(dict(r, elo_diff=gap, elo_band=elo_band(gap), winner=classify_winner(r['home_goals'], r['away_goals'], p['pre_home'], p['pre_away'])))
    return dict(c.current_elo), out, seed


bare = lambda b: [{k: v for k, v in r.items() if k != 'avg_booking_points'} for r in b]
if __name__ == '__main__':
    J = [row(g, id=x['match_id'], dup=bool(first)) for x, g, first in recs]
    X = [row(g, id=None, dup=False) for g in missing]
    ids = sorted(J, key=lambda r: r['id']); when = lambda r: r['tk']; nodup = [r for r in J if not r['dup']]
    leeds = [r for r in X if r['date'] == '2026-09-14']
    base, bout, s0 = chain(ids)
    print('baseline equals current_elo.json:', base == ship, '| elo_bands.json (excl. cards):', bare(calculate_elo_bands(bout)) == bare(bands0), '| promoted seed', s0)
    sc = {'reorder only': sorted(J, key=when), 'dups out': sorted(nodup, key=when), 'missing in': sorted(J + X, key=when), 'all': sorted(nodup + X, key=when)}
    res = {k: chain(v) for k, v in sc.items()}; new = res['all'][0]; o = res['reorder only'][0]
    print('promoted seed by scenario', {k: v[2] for k, v in res.items()}, '| with the last 2025/26 round included, stored data:', chain(ids, '2026-06-30')[2])
    ls = chain(sorted(J + leeds, key=when))[0]; print('Leeds v Newcastle 2026-09-14 alone:', leeds[0]['home_goals'], '-', leeds[0]['away_goals'], {t: ls[t] - o[t] for t in ('Leeds', 'Newcastle')})
    late = chain(ids, '2026-06-30')[0]; print('late-seed effect alone:', {t: late[t] - base[t] for t in ship if late[t] != base[t]})
    clubs = sorted({g['h'] for g in G if g['y'] == 2027}, key=lambda t: -ship[t]); rank = lambda e: {t: i + 1 for i, t in enumerate(sorted(clubs, key=lambda t: -e[t]))}
    a, b = rank(ship), rank(new)
    print('swapped dates: 0 for every club (the chain runs in match_id order and never reads the date)')
    print('club             now  corrected  change | missing  dups  order | rank of 20')
    for t in clubs:
        print(f'{t:15s} {ship[t]:5d} {new[t]:9d} {new[t]-ship[t]:+8d} | {res["missing in"][0][t]-o[t]:+6d} {res["dups out"][0][t]-o[t]:+6d} {o[t]-ship[t]:+6d} | {a[t]}->{b[t]}')
    d = [abs(new[t] - ship[t]) for t in clubs]; print('mean abs change', np.mean(d), 'max', max(d))
    nb = calculate_elo_bands(res['all'][1]); print('band  games now->corrected  stronger  draw  weaker  over2.5')
    for p, q in zip(bands0, nb):
        print(f"{p['band']:3d}  {p['total_games']}->{q['total_games']}  " + '  '.join(f"{100*p[k]:.1f}->{100*q[k]:.1f}" for k in ('stronger_win_pct', 'draw_pct', 'weaker_win_pct', 'over_25_pct')))
    mv, ch = [], 0
    for h, w in itertools.permutations(clubs, 2):
        ch += elo_band(ship[h] - ship[w]) != elo_band(new[h] - new[w])
        p, q = get_venue_adjusted_probabilities(ship[h], ship[w], bands0), get_venue_adjusted_probabilities(new[h], new[w], nb)
        mv.append((round(max(abs(p[k] - q[k]) for k in p), 4), h, w))
    print('fixtures changing band', ch, 'of', len(mv), '| largest 1x2 move per fixture: median', np.median([m[0] for m in mv]), 'max', max(mv), '| over 5 points:', sum(m[0] > .05 for m in mv))
    print('stored upcoming fixtures, home/draw/away %')
    for f in json.load(open(D / 'upcoming_fixtures.json')):
        h, w = f['home_team'], f['away_team']
        if h in new and w in new:
            p, q = get_venue_adjusted_probabilities(ship[h], ship[w], bands0), get_venue_adjusted_probabilities(new[h], new[w], nb)
            print(f'  {h} v {w}: band {elo_band(ship[h]-ship[w])}->{elo_band(new[h]-new[w])} ', ' '.join(f'{100*p[k]:.1f}->{100*q[k]:.1f}' for k in p))
