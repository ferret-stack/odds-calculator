"""
List every fault in data/matches_data.json against the football-data.co.uk
CSVs, and show what they do to the Poisson replay. Read-only on the data;
writes out/matches_data_faults.csv. Results only, no 2025/26 scoring.
"""
from poisson_replay import *


def match_records():
    """(records, missing, G): JSON records tied to CSV games, and CSV games absent from the JSON."""
    G = load()
    idx = collections.defaultdict(list)
    for g in G:
        idx[g['h'], g['a']].append(g)

    def find(x):
        d = x['date']; t = d[:5] + d[8:] + '-' + d[5:7]
        near = lambda g: abs((datetime.fromisoformat(g['date']) - datetime.fromisoformat(d)).days) <= 3
        for test in (lambda g: g['date'] == d, lambda g: g['date'] == t, near):
            hit = [g for g in idx[x['home_team'], x['away_team']] if test(g)]
            if hit:
                return hit[0]
        raise ValueError(f'no CSV game for {x["match_id"]}')

    recs, seen = [], {}
    for x in json.load(open(LIVE / 'data' / 'matches_data.json')):
        if 'home_goals' not in x:
            continue
        g = find(x); k = (g['date'], g['h'])
        assert (x['home_goals'], x['away_goals']) == (g['hg'], g['ag']), x['match_id']
        recs.append((x, g, seen.get(k)))
        seen.setdefault(k, x['match_id'])
    return recs, [g for g in G if (g['date'], g['h']) not in seen], G


if __name__ == '__main__':
    recs, missing, G = match_records()
    rows = [('missing', '', '', g['date'], g['h'], g['a'], '') for g in missing]
    rows += [('duplicate', x['match_id'], x['date'], g['date'], g['h'], g['a'], f'repeats match_id {first}') for x, g, first in recs if first]
    rows += [('swapped_date', x['match_id'], x['date'], g['date'], g['h'], g['a'], '') for x, g, _ in recs if x['date'] != g['date']]
    with open(S / 'matches_data_faults.csv', 'w', newline='') as f:
        w = csv.writer(f, lineterminator='\n'); w.writerow(('fault', 'match_id', 'stored_date', 'true_date', 'home', 'away', 'note')); w.writerows(rows)
    lab = {**LAB, SEALED: '2025/26'}; season = {(g['date'], g['h']): g['y'] for g in G}
    c = collections.Counter((r[0], season[r[3], r[4]]) for r in rows)
    print('season    in CSV  missing  duplicate  swapped_date')
    for y in range(2021, 2028):
        print(f'{lab[y]:9s} {sum(g["y"] == y for g in G):6d} {c["missing", y]:8d} {c["duplicate", y]:10d} {c["swapped_date", y]:13d}')
    print('totals', dict(collections.Counter(r[0] for r in rows)))
    J = sorted((dict(g) for _, g, _ in recs), key=lambda g: (g['date'], g['time'], g['h']))
    print('current grid replayed on the file as stored (true dates, duplicates counted), both teams >=10 earlier')
    calib(prim(walk(J, [CUR], TUNE + HOLD)), CUR, 'file')
