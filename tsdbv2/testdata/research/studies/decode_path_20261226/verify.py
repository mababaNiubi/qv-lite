import json
from pathlib import Path
h=Path(__file__).resolve().parent
def load(n):return [json.loads(x) for x in (h/(n+'.jsonl')).read_text().splitlines()]
for name,count in [('db',10),('mixdb',10),('kernel',16),('random',40),('reads',44),('mixreads',20)]:
 a=load(name);assert len(a)==count
 if name.endswith('db'):
    for x in a:
        assert x['w']['n']==x['check']['visible']
        assert x['check']['parts']==x['check']['partitions']
        assert sum(v[0] for k,v in x['files'].items() if '/wal/' not in k)==x['size']
        if not x.get('di',x.get('direct')):
            assert json.loads((h.parent/'headroom_20261226'/(x['n']+'.json')).read_text())['bytes']==x['size']
        if name=='mixdb':assert x.get('mixed',0)*4==x.get('rejected',0)
 if name=='kernel':assert all(not x['bad'] for x in a)
 if name=='random':
    for k in ['cold','repeat','new']:
        assert len({(x['panel'],x['typ'],x[k][-1]) for x in a})==4
 if name.endswith('reads'):
    for k in ['short','long','moving']:assert len({(x['panel'],x[k][-1]) for x in a})==5
 print(name,len(a),'OK')
