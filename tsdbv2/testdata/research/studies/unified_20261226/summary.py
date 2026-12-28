from pathlib import Path
from statistics import median
import json
h=Path(__file__).parent
def read(f):
    data={}
    for s in (h/f).read_text().splitlines():
        x=json.loads(s);c=x['check']
        assert c['visible']==x['write']['n']
        assert c['partitions']==x['query']['parts']==c['parts']==sum(k.endswith('.qvp') for k in x['files'])
        for i,k in enumerate(['bytes','disk']):assert x[k]==sum(z[i] for f,z in x['files'].items() if '/wal/' not in f)
        data.setdefault((x['panel'],x['v']),[]).append(x)
    return data
def stat(d,p,v,k='bytes'):return median(x[k] for x in d[p,v])
a=read('full.jsonl');b=read('second.jsonl');c=read('fresh.jsonl');d=read('pair.jsonl')
assert (len(a),len(b),len(c),len(d))==(26,13,9,4)
print('# 数值舍入集合对照\n\n单位为字节。第二版冻结后独立运行，比较物理长度，不用跨时段速度推断提速。\n')
print('|面板|上轮保守版|区间首版|区间第二版|第二版对保守版|第二版分配 B|第二版 B/点|')
print('|---|---:|---:|---:|---:|---:|---:|')
sums=[0,0,0]
for p,v in b:
    x,y,z=stat(a,p,'budget'),stat(a,p,'uni'),stat(b,p,'uni')
    assert all(a[p,'budget'][0]['check']['visible']==r['check']['visible'] for r in b[p,v])
    print(f"|{p}|{x:,.0f}|{y:,.0f}|{z:,.0f}|{z/x-1:+.2%}|{stat(b,p,v,'disk'):,.0f}|{z/b[p,v][0]['check']['visible']:.3f}|")
    if p not in ('mixed','edge'):sums=[aa+bb for aa,bb in zip(sums,(x,y,z))]
x,y,z=sums
print(f'\n实测 11 库 {x:,.0f} / {y:,.0f} / {z:,.0f} B，第二版比保守版 {z/x-1:+.2%}，比首版 {z/y-1:+.2%}。')
print('\n## 独立种子，127 条测线，245237 点，123 种分母\n')
print('|算式|上轮保守版|区间首版|区间第二版|第二版对保守版|第二版分配 B|第二版 B/点|')
print('|---|---:|---:|---:|---:|---:|---:|')
for p in ['divide','multiply','mixedops']:
    x,y,z=[stat(c,p,v) for v in ['budget','first','round']]
    print(f"|{p}|{x:,.0f}|{y:,.0f}|{z:,.0f}|{z/x-1:+.1%}|{stat(c,p,'round','disk'):,.0f}|{z/245237:.3f}|")
print('\n三个面板分别用整数直接除以分母、乘已舍入倒数、按奇偶交替。属于受控合成实验，不能替代真实现场。每种做法只测一次，时间、内存和抽样 WAL、QVP、其他文件峰值见 fresh.jsonl 及 second.jsonl。')
