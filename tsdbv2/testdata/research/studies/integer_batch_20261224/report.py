from collections import Counter,defaultdict
from pathlib import Path
import csv,json,sys
here=Path(__file__).resolve().parent
old=here.parent/'block_values_20261224'
def rows(path):
 with path.open(encoding='utf-8-sig') as f:yield from csv.DictReader(f)
def load(which):
 data=defaultdict(Counter)
 for r in rows(here/(which+'.csv')):
    data[r['panel'],r['rank']].update({k:int(v) for k,v in r.items() if k not in ('panel','rank','id')})
 return data
def base(which):
 prior=defaultdict(Counter)
 if which=='sample':
    for r in rows(old/'results.csv'):
        if r['mode']=='2' and r['size']=='1024':prior[r['panel']].update(n=int(r['points']),b=int(r['bytes']))
    for n,x in prior.items():
        for g in json.loads((old/(n+'.json')).read_bytes())['groups']:x.update(bz=g['sizes']['1024']['bz'],whole=g['whole'])
 else:
    bz=json.loads((here.parent/'compression_gap_20261223/go_hybrid_results.json').read_bytes())['panels']
    for r in rows(old/'full.csv'):
        if r['size']=='1024':prior[r['panel']].update(n=int(r['points']),b=int(r['bytes']),whole=bz[r['panel']]['value_bz2_bytes'])
    for r in rows(old/'full_bz.csv'):
        if r['size']=='1024':prior[r['panel']].update(bz=int(r['bytes']))
 return prior
if __name__=='__main__':
 which=sys.argv[1]
 data=load(which);prior=base(which)
 print('name n oldB bz whole A B rank% header grid mask table ans low repair raw')
 for name,c in prior.items():
    a,b=data[name,'false'],data[name,'true']
    n=c['n'];assert a['n']==b['n']==n
    print(name,n,*[round(v/n,3) for v in (c['b'],c['bz'],c['whole'],a['bytes'],b['bytes'])],round(100*b['ranked']/n,1),*[round(b[k]/n,3) for k in 'header grid mask table ans low repair raw'.split()])
