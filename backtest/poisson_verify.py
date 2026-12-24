"""Check the replay against production calculate_poisson, cell by cell."""
import tempfile
from poisson_replay import *
import io,contextlib
G=load(); T=[g for g in G if g['y'] in TUNE]
from odds_calculator import OddsCalculator
with contextlib.redirect_stdout(io.StringIO()): calc=OddsCalculator(data_dir=tempfile.mkdtemp())
random.seed(7); worst=0;n=0
for g in random.sample(T[30:],150):
    pr=[p for p in G if p['date']<g['date']]
    calc.matches_data=[dict(date=p['date'],home_team=p['h'],away_team=p['a'],home_goals=p['hg'],away_goals=p['ag']) for p in pr]
    calc.current_elo={g['h']:1,g['a']:1}
    M=calc.calculate_poisson(g['h'],g['a'])['matrix']
    H=[(p['hg'],p['ag']) if p['h']==g['h'] else (p['ag'],p['hg']) for p in pr if g['h'] in(p['h'],p['a'])]
    A=[(p['hg'],p['ag']) if p['h']==g['a'] else (p['ag'],p['hg']) for p in pr if g['a'] in(p['h'],p['a'])]
    if not H or not A: assert M==[]; continue
    lg=sum(p['hg']+p['ag'] for p in pr)/len(pr)/2
    worst=max(worst,np.abs(np.array(M)-grid(*lam(H,A,10,0,lg))).max()); n+=1
print('games compared',n,'largest cell difference vs production calculate_poisson',worst)
