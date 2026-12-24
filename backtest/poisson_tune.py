"""Choose window and shrinkage on 2020/21-2023/24 only; writes out/poisson_chosen.json."""
from poisson_replay import *
G=load(); CF=[(N,s) for N in WINDOWS for s in SH]
rs=walk(G,CF,TUNE); P=prim(rs); print('tune scored',len(P),'of',len(rs),'priced; games in tune',sum(g['y'] in TUNE for g in G))
t={c:np.mean([[*losses(r,c)[:3]] for r in P],axis=0) for c in CF}
for k,nm in enumerate(('exact-score','3+ goals','H/D/A')):
    print(nm,'log loss, n =',len(P)); print('  N   '+' '.join(f's={s:<5}' for s in SH))
    for N in WINDOWS: print(f'  {N:2d}  '+' '.join(f'{t[N,s][k]:.4f} ' for s in SH))
A=min((c for c in CF if c[1]==0 and c[0]!=10),key=lambda c:t[c][0]); B=min((c for c in CF if c[0]==10 and c[1]>0),key=lambda c:t[c][0]); C=min(CF,key=lambda c:t[c][0])
json.dump(dict(A=A,B=B,C=C),open(S/'poisson_chosen.json','w')); print('CHOSEN',dict(A=A,B=B,C=C))
