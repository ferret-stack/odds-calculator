"""Holdout report for the frozen settings, plus the ELO, market and new-team comparisons."""
from poisson_replay import *
ch={k:tuple(v) for k,v in json.load(open(S/'poisson_chosen.json')).items()}
CF=[CUR,*ch.values()]; NM={CUR:'current (10g, 0%)',ch['A']:f'A {ch["A"]}',ch['B']:f'B {ch["B"]}',ch['C']:f'C {ch["C"]}'}
G=load(); ALL=walk(G,CF,TUNE+HOLD); P=prim(ALL); by=lambda rs,ys:[r for r in rs if r['g']['y'] in ys]
print('=== TASK 1 current grid. calibration: predicted%>actual%')
for nm,rs in (('PRIMARY both teams >=10 earlier',P),('ALL PRICED',ALL)):
    print(nm)
    for y in TUNE+HOLD: calib(by(rs,(y,)),CUR,LAB[y])
    calib(by(rs,TUNE),CUR,'TUNE'); calib(by(rs,HOLD),CUR,'HOLDOUT'); calib(rs,CUR,'POOLED')
    for y in TUNE+HOLD: summ(by(rs,(y,)),CUR,LAB[y])
    summ(by(rs,TUNE),CUR,'TUNE'); summ(by(rs,HOLD),CUR,'HOLDOUT'); summ(rs,CUR,'POOLED')
print('=== TASK 2 holdout, primary')
H=by(P,HOLD); 
for c in CF: summ(H,c,NM[c])
for c in CF[1:]:
    for k,nm in enumerate(('exact','3+','HDA')):
        d,lo,hi=boot(H,c,CUR,k); print(f'  {NM[c]:16s} {nm:6s} diff={d:+.4f} CI [{lo:+.4f},{hi:+.4f}] beats={"YES" if hi<0 else "NO"}')
for y in HOLD:
    for c in CF: summ(by(H,(y,)),c,LAB[y]+' '+NM[c])
print('calibration holdout'); 
for c in CF: calib(H,c,NM[c][:12])
print('=== TASK 3')
def elo_probs(G):
    calc=ELOCalculator(k_factor=20,home_advantage=100,use_mov=True,default_elo=SEED_ELO); done=[]; bands=[]; bd=None; cy=None; out={}; dg=0
    for g in G:
        y=g['y']
        if y!=cy:
            mem={x['h'] for x in G if x['y']==y}
            if cy is None: 
                for t in mem: calc.current_elo[t]=SEED_ELO
            else:
                pm={x['h'] for x in G if x['y']==cy}; b4=[t for t,_ in league_table([d for d in done if d['y']==cy])[-4:]]
                av=round(sum(calc.current_elo[t] for t in b4)/4)
                for t in mem-pm:
                    if t not in calc.current_elo or y==2027: calc.current_elo[t]=av
            cy=y
        if g['date']!=bd: bands=calculate_elo_bands(done); bd=g['date']
        he,ae=calc.current_elo[g['h']],calc.current_elo[g['a']]; b=elo_band(abs(he-ae)); row=bands[b-1] if bands else None
        if y!=SEALED and row and row['stronger_win_pct']+row['draw_pct']+row['weaker_win_pct']>0:
            q=get_venue_adjusted_probabilities(he,ae,bands); out[id(g)]=np.array([q['home_win'],q['draw'],q['away_win']])
        m=dict(y=y,home_team=g['h'],away_team=g['a'],home_goals=g['hg'],away_goals=g['ag'],home_elo=he,away_elo=ae,elo_band=b,winner=classify_winner(g['hg'],g['ag'],he,ae))
        calc.process_match(g['h'],g['a'],g['hg'],g['ag'],g['date'],update_history=False)

        done.append(m)
    return out
# same-day safety: bands are rebuilt only when the date changes, before that day's games are added
E0=elo_probs(G); OUT=lambda g:0 if g['hg']>g['ag'] else 1 if g['hg']==g['ag'] else 2
def tab(rs,title):
    use=[r for r in rs if r['g'].get('avg') is not None and r['g'].get('avgc') is not None and id(r['g']) in E0]
    v={'ELO bands':[E0[id(r['g'])] for r in use],'market pre-closing':[r['g']['avg'] for r in use],'market closing':[r['g']['avgc'] for r in use]}
    for c in CF: v[NM[c]]=[r['m'][c]['hda'] for r in use]
    print(title,'n =',len(use),'dropped',len(rs)-len(use))
    L={}
    for k,ps in v.items():
        p=np.array([q[OUT(r['g'])] for q,r in zip(ps,use)]); L[k]=-np.log(np.maximum(p,FLOOR)); print(f'   {k:20s} {L[k].mean():.4f}  floor hits {int((p<FLOOR).sum())}  capped at 1%: {-np.log(np.maximum(p,.01)).mean():.4f}')
    dates=np.array([r['g']['date'] for r in use]); u,ix=np.unique(dates,return_inverse=True); rg=np.random.default_rng(1).integers(0,len(u),(10000,len(u))); n=np.bincount(ix)
    def ci(a,b):
        s=np.bincount(ix,L[a]-L[b]); q=s[rg].sum(1)/n[rg].sum(1); return f'{(L[a]-L[b]).mean():+.4f} [{np.percentile(q,2.5):+.4f},{np.percentile(q,97.5):+.4f}]'
    for a,b in ((NM[CUR],'ELO bands'),(NM[ch['C']],'ELO bands'),(NM[ch['C']],'market pre-closing'),('ELO bands','market pre-closing')): print('     diff',a,'minus',b,ci(a,b))
for y in (2022,2023,2024)+HOLD: tab(by(P,(y,)),LAB[y])
tab(by(P,(2022,2023,2024)),'TUNE ex 2020/21'); tab(by(P,HOLD),'HOLDOUT')
print('=== TASK 4')
later=[r for r in ALL if r['g']['y']!=2021]
mn=lambda r:min(r['nh'],r['na']); RET=lambda r,lo,hi:(r['rh'] and lo<=r['rhn']<hi) or (r['ra'] and lo<=r['ran']<hi)
for per,ys in (('TUNE ex 2020/21',(2022,2023,2024)),('HOLDOUT',HOLD)):
    z=by(later,ys)
    for nm,f in (('a team with 1-9 earlier',lambda r:mn(r)<10),('a team with 10-29 earlier',lambda r:10<=mn(r)<30),('both teams 30+',lambda r:mn(r)>=30),('returner in its first 10 back',lambda r:RET(r,0,10)),('returner, games 11+',lambda r:RET(r,10,99)),('both 30+, no returner',lambda r:mn(r)>=30 and not RET(r,0,99))):
        q=[r for r in z if f(r)]
        for c in (CUR,ch['C']): summ(q,c,f'{nm}|{NM[c][:9]}') if q else print(nm,'n=0')
    print(per,'^^^')
    for nm,f in (('new team 1-29 earlier',lambda n,r,k:n<30),('returner first 10',lambda n,r,k:r and k<10),('returner 11+',lambda n,r,k:r and k>=10)):
        V=collections.defaultdict(list); T=collections.Counter()
        for r in z:
            g=r['g']
            for t,n,rt,k,o in ((g['h'],r['nh'],r['rh'],r['rhn'],0),(g['a'],r['na'],r['ra'],r['ran'],1)):
                if f(n,rt,k):
                    T[t]+=1; gf,ga=(g['hg'],g['ag']) if o==0 else (g['ag'],g['hg'])
                    for c in (CUR,ch['C']): V[c].append((r['l'][c][o],r['l'][c][1-o],gf,ga))
        for c in (CUR,ch['C']):
            if V[c]: m=np.mean(V[c],axis=0); print(f'  team-games {nm:22s} {NM[c][:9]} n={len(V[c])} scored pred {m[0]:.2f} act {m[2]:.2f} | conceded pred {m[1]:.2f} act {m[3]:.2f}')
        print('     teams',dict(T))
print('no-history games not priceable:',{LAB[y]:sum(g['y']==y for g in G)-len(by(ALL,(y,))) for y in TUNE+HOLD})
print('=== CROSS-CHECK on matches_data.json records (dates corrected, dups and gaps kept)')
from matches_data_audit import match_records
J=[dict(g) for _,g,_ in match_records()[0]]
J.sort(key=lambda g:(g['date'],g['time'],g['h'])); jr=walk(J,[CUR],TUNE+HOLD); seen=set(); ju=[]
for r in jr:
    k=(r['g']['date'],r['g']['h']); 
    if k not in seen: seen.add(k); ju.append(r)
for nm,rs in (('json >=10',prim(ju)),('json all',ju)): calib(rs,CUR,nm); summ(rs,CUR,nm)
