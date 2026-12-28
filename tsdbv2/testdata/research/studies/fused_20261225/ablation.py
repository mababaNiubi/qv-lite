from pathlib import Path
from statistics import median
import json
h=Path(__file__).resolve().parent
rows=[json.loads(l) for f in ['final.jsonl','local.jsonl'] for l in (h/f).read_text().splitlines()]
print('# 同格式频表对照\n\n只改变普通 rANS 频表和随之改变的熵流。独立表为一次完整写库重开校验，其他两列为正式轮次的文件长度中位数。负的节省代表增大。\n')
print('|面板|上轮 win B|融合独立表 B|融合共享表 B|合表节省 B|节省 B/点|占 win 到融合净节省|')
print('|---|---:|---:|---:|---:|---:|---:|')
for p in ['field','bdg','building-all','buoy']:
    r=[x for x in rows if x['panel']==p]
    for x in r:
        assert x['check']['visible']==x['write']['n'] and x['check']['parts']==x['check']['partitions']==sum(k.endswith('.qvp') for k in x['files'])
        assert x['bytes']==sum(v[0] for k,v in x['files'].items() if '/wal/' not in k)
    a,b,c=[median(x['bytes'] for x in r if x['v']==v) for v in ['win','local','fused']]
    print(f"|{p}|{a:.0f}|{b:.0f}|{c:.0f}|{b-c:.0f}|{(b-c)/r[0]['write']['n']:.5f}|{(b-c)/(a-c):.1%}|")
