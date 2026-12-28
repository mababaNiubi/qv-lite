import json,statistics as st
from pathlib import Path
h=Path(__file__).parent
base=[json.loads(l) for l in (h/'final.jsonl').read_text().splitlines()]
runs=[json.loads(l) for l in (h/'budget.jsonl').read_text().splitlines()]
assert len(runs)==19
for x in runs:
    assert x['check']['visible']==x['write']['n']
    assert x['check']['partitions']==x['check']['parts']==x['query']['parts']==sum(f.endswith('.qvp') for f in x['files'])
    for j,k in enumerate(['bytes','disk']):assert x[k]==sum(v[j] for f,v in x['files'].items() if '/wal/' not in f)
    for k in ('short','moving','long'):
        assert {y['query'][k][2] for y in base if y['panel']==x['panel']}=={x['query'][k][2]}
print('# 限制比价范围的补测\n\n大面板同批两个相反顺序。数值依次为上一轮融合版 / 保守版。只用同轮数据比较时间。\n')
print('|面板|顺序|写入 s|写入 CPU s|固定短窗 P50 µs|多位置 P50 µs|整线 P50 µs|')
print('|---|---|---:|---:|---:|---:|---:|')
for name in ['field','bdg']:
    for r in [0,1]:
        d={x['v']:x for x in runs if x['panel']==name and x['r']==r}
        def pair(fn):
            return ' / '.join(f'{fn(d[v]):.3f}' for v in ['fused','budget'])
        print('|'+'|'.join([name,'融合先' if r==0 else '保守先',pair(lambda x:x['write']['seconds']),pair(lambda x:x['write']['cpu'])]+[pair(lambda x:x['query'][k][0]/1000) for k in ['short','moving','long']])+'|')
print('\n小面板各补测一次，融合与成本版的长度来自正式组。汇总不计合成面板。\n')
print('|面板|融合版 B|成本版 B|保守版 B|保守分配 B|保守 B/点|')
print('|---|---:|---:|---:|---:|---:|')
total=0
for name in dict.fromkeys(x['panel'] for x in base):
    def med(source,v,k):
        return st.median(x[k] for x in source if x['v']==v and x['panel']==name)
    size=med(runs,'budget','bytes')
    n=next(x['check']['visible'] for x in runs if x['panel']==name)
    print(f"|{name}|{med(base,'fused','bytes'):.0f}|{med(base,'cost','bytes'):.0f}|{size:.0f}|{med(runs,'budget','disk'):.0f}|{size/n:.3f}|")
    if name not in ['edge','mixed']:total+=size
print(f'\n保守版合计 {total:,.0f} B。')
