"""
Shared code for the Premier League Poisson replay (NOTES.md section 11).

Read-only. Walk-forward replay of odds_calculator.calculate_poisson, with an
optional window length N and shrinkage s towards the league mean. Rules were
fixed in out/poisson_plan.md before anything was scored.

HOLDOUT: this opens docs/historical/2026.csv directly, bypassing the guard in
backtest/data.py, by the user's decision of 2026-12-24: 2025/26 RESULTS feed
windows, league mean, ELO and bands. Its odds are never read, and walk()
refuses to score it.

2026/27 lives in data/E0_2627.csv and data/matches_data.json, which are current
on main only. Point ODDS_LIVE_ROOT at a checkout of main to run these scripts
from another branch:

    ODDS_LIVE_ROOT=/path/to/main python3 backtest/poisson_verify.py
    ... poisson_tune.py, then poisson_holdout.py, matches_data_audit.py,
        elo_impact.py

Needs numpy and scipy; poisson_verify.py also needs the full requirements.txt.
"""
import csv,sys,json,math,collections,random,os
from datetime import datetime
from pathlib import Path
import numpy as np
from scipy.special import gammaln
REPO=Path(__file__).resolve().parent.parent; S=REPO/'backtest'/'out'
LIVE=Path(os.environ.get('ODDS_LIVE_ROOT',REPO)); R=str(LIVE)+'/'
sys.path.insert(0,str(REPO))
from elo_calculator import (ELOCalculator,SEED_ELO,calculate_elo_bands,classify_winner,elo_band,get_venue_adjusted_probabilities)
from tools.rebuild_elo import league_table
src=open(REPO/'odds_calculator.py').read(); i=src.index('TEAM_NAME_CHANGES = ['); j=src.index('\n]\n',i)
_ns={}; exec(src[i:j+3],_ns)
def std(t):
    for a,b in _ns['TEAM_NAME_CHANGES']:
        if a in t: return b
    return 'Sheffield Utd' if t=='Sheffield United' else t
SEALED=2026; TUNE=(2021,2022,2023,2024); HOLD=(2025,2027)
LAB={2021:'2020/21',2022:'2021/22',2023:'2022/23',2024:'2023/24',2025:'2024/25',2027:'2026/27*'}
FLOOR=1e-6; WINDOWS=(10,15,20,30); SH=[round(.1*k,1) for k in range(11)]
def load():
    out=[]
    for y in range(2021,2028):
        f=R+(f'docs/historical/{y}.csv' if y<2027 else 'data/E0_2627.csv')
        for r in csv.DictReader(open(f,encoding='utf-8-sig')):
            if not r['HomeTeam'] or not r['FTHG']: continue
            g=dict(y=y,date=datetime.strptime(r['Date'],'%d/%m/%Y').date().isoformat(),time=r['Time'],h=std(r['HomeTeam']),a=std(r['AwayTeam']),hg=int(r['FTHG']),ag=int(r['FTAG']))
            if y!=SEALED:
                for k,p in (('avg','Avg'),('avgc','AvgC')):
                    try: o=[float(r[p+c]) for c in 'HDA']
                    except (ValueError,KeyError): o=None
                    if o and min(o)>1:
                        q=1/np.array(o); g[k]=q/q.sum()
            out.append(g)
    out.sort(key=lambda g:(g['date'],g['time'],g['h'])); return out
LG=gammaln(np.arange(16)+1)
def pmf(l):
    if l<=0: v=np.zeros(16); v[0]=1; return v
    return np.exp(np.arange(16)*math.log(l)-l-LG)
def grid(lh,la): return np.round(np.outer(pmf(lh),pmf(la)),6)
I,J=np.indices((16,16)); OV=(I+J)>=3; HW=I>J; DR=I==J; AW=I<J
def score(M,g):
    T=M.sum(); o=M[OV].sum()/T; hda=np.array([M[HW].sum(),M[DR].sum(),M[AW].sum()])/T
    return dict(p3=o,ex=M[g['hg'],g['ag']]/T,hda=hda)
def lam(H,A,N,s,lg):
    f=lambda L,k:(1-s)*round(float(np.mean([x[k] for x in L[-N:]])),1)+s*lg
    hf,ha,af,aa=f(H,0),f(H,1),f(A,0),f(A,1)
    return hf/lg*(aa/lg)*lg*1.1, af/lg*(ha/lg)*lg*.9
def walk(games,configs,seasons,history=None):
    """Score `games` in `seasons` for each (N,s), using only games dated strictly earlier."""
    assert SEALED not in seasons
    hist=collections.defaultdict(list); tot=n=0; pend=[]; res=[]; seas=collections.defaultdict(set)
    for g in games: seas[g['h']].add(g['y']); seas[g['a']].add(g['y'])
    inseason=collections.Counter()
    def flush():
        nonlocal tot,n,pend
        for p in pend:
            hist[p['h']].append((p['hg'],p['ag'])); hist[p['a']].append((p['ag'],p['hg'])); tot+=p['hg']+p['ag']; n+=1
            inseason[p['h'],p['y']]+=1; inseason[p['a'],p['y']]+=1
        pend=[]
    for g in games:
        if pend and pend[0]['date']!=g['date']: flush()
        if g['y'] in seasons:
            H,A=hist[g['h']],hist[g['a']]
            if H and A:
                lg=tot/n/2; r=dict(g=g,nh=len(H),na=len(A),m={},l={})
                for t,k in (('h','rh'),('a','ra')):
                    tm=g[t]; prev=[q for q in seas[tm] if q<g['y']]
                    r[k]=bool(prev) and (g['y']-1) not in seas[tm]; r[k+'n']=inseason[tm,g['y']]
                for c in configs:
                    l=lam(H,A,c[0],c[1],lg); r['l'][c]=l; r['m'][c]=score(grid(*l),g)
                res.append(r)
        pend.append(g)
    return res
def ll(p): return -math.log(max(p,FLOOR))
def losses(r,c):
    m=r['m'][c]; g=r['g']; o=g['hg']+g['ag']>=3; k=0 if g['hg']>g['ag'] else 1 if g['hg']==g['ag'] else 2
    return ll(m['ex']),ll(m['p3'] if o else 1-m['p3']),ll(m['hda'][k]),m['ex']<FLOOR
BK=[(0,.35,'<35%'),(.35,.45,'35-45%'),(.45,.55,'45-55%'),(.55,.65,'55-65%'),(.65,1.01,'65%+')]
def calib(rs,c,title):
    print(f'{title:12s}',end='')
    for a,b,_ in BK:
        z=[(r['m'][c]['p3'],r['g']['hg']+r['g']['ag']>=3) for r in rs if a<=r['m'][c]['p3']<b]
        print(f"  {100*np.mean([q[0] for q in z]):3.0f}>{100*np.mean([q[1] for q in z]):3.0f} n={len(z):<4d}" if z else '     -    n=0  ',end='')
    print()
def summ(rs,c,title):
    L=np.array([losses(r,c) for r in rs]); p=np.mean([r['m'][c]['p3'] for r in rs]); a=np.mean([r['g']['hg']+r['g']['ag']>=3 for r in rs])
    print(f'{title:34s} n={len(rs):4d} exact={L[:,0].mean():.4f} floor={int(L[:,3].sum()):2d} 3+={L[:,1].mean():.4f} HDA={L[:,2].mean():.4f}  3+pred={p:.3f} act={a:.3f}')
def boot(rs,c,b,k,seed=1):
    D=collections.defaultdict(list)
    for r in rs: D[r['g']['date']].append(losses(r,c)[k]-losses(r,b)[k])
    s=np.array([sum(v) for v in D.values()]); n=np.array([len(v) for v in D.values()])
    ix=np.random.default_rng(seed).integers(0,len(s),(10000,len(s)))
    q=s[ix].sum(1)/n[ix].sum(1); return s.sum()/n.sum(),*np.percentile(q,[2.5,97.5])
prim=lambda rs:[r for r in rs if min(r['nh'],r['na'])>=10]
CUR=(10,0.0)
