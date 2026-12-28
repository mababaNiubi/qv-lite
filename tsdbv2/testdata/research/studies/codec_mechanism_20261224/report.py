import csv,json,random
from pathlib import Path
from collections import Counter,defaultdict
here=Path(__file__).resolve().parent
data=defaultdict(Counter)
with (here/'sizes.csv').open() as f:
    for r in csv.DictReader(f):
        data[r['name'],r['size'],r['variant'],r['id']].update({k:int(r[k]) for k in ('rows','raw','zstd','bz2')})
for n in ('field','bdg'):
    groups=json.loads((here.parent/'block_values_20261224'/(n+'.json')).read_bytes())['groups']
    for k in ('1024','0'):
        for v in '012':
            g=[data[n,k,v,str(row['ids'][0])] for row in groups]
            for a,b in zip(g,groups):
                assert a['rows']==b['sizes']['1024']['n']
                if v=='0':assert a['bz2']==(b['whole'] if k=='0' else b['sizes'][k]['bz']-12*b['sizes'][k]['blocks'])
            c=sum(g,Counter())
            print(n,k,v,c['rows'],*[round(c[t]/c['rows'],3) for t in ('raw','zstd','bz2')])
        rng=random.Random(123)
        for v,t,u,s in [('2','bz2','0','bz2'),('0','zstd','2','zstd'),('0','bz2','2','zstd')]:
            pairs=[(data[n,k,v,str(row['ids'][0])][t],data[n,k,u,str(row['ids'][0])][s]) for row in groups]
            def diff(p):return round(100*(sum(a for a,b in p)/sum(b for a,b in p)-1),1)
            vals=sorted(diff(rng.choices(pairs,k=len(pairs))) for _ in range(1000))
            print(v,t,u,s,diff(pairs),vals[25],vals[974])
