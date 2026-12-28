from pathlib import Path
from statistics import median
import json
h=Path(__file__).resolve().parent
m={}
for line in (h/'fast.jsonl').read_text().splitlines():
    x=json.loads(line)
    assert x['check']['visible']==x['write']['n']
    assert x['check']['parts']==x['check']['partitions']==sum(k.endswith('.qvp') for k in x['files'])
    m.setdefault(x['panel'],{})[x['r'],x['v']]=x
assert len(m)==5
print('|面板|V2 / fast B|短窗 P50 µs，第一轮|短窗 P50 µs，第二轮|多位置 P50 µs 中位|写入 s 中位|')
print('|---|---:|---:|---:|---:|---:|')
for name,d in m.items():
    assert len(d)==4
    def pair(fn,r=(0,1),fmt='.1f'):
        return ' / '.join(format(median(fn(d[i,v]) for i in r),fmt) for v in ['v2','fast'])
    print('|'+name+'|'+'|'.join([pair(lambda x:x['bytes'],fmt='.0f'),*[pair(lambda x:x['query']['short'][0]/1000,[r]) for r in [0,1]],pair(lambda x:x['query']['moving'][0]/1000),pair(lambda x:x['write']['seconds'],fmt='.3f')])+'|')
