import json,random
from collections import Counter
from pathlib import Path
here=Path(__file__).parent
def read(k):return json.loads((here/(k+'.json')).read_bytes())
def total(rows):
    c=Counter()
    for row in rows:c.update(row)
    return c
def table(title,head,lines):
    return ['## '+title,'','|'+head+'|','|'+'---|'*(1+head.count('|'))]+['|'+'|'.join(str(round(x,2)) if isinstance(x,float) else str(x) for x in row)+'|' for row in lines]+['']
base=json.loads((here.parent/'compression_gap_20261223/go_hybrid_results.json').read_bytes())['panels']
A,B,C,D=[],[],[],[]
streams=read('streams')
dist=read('distance')
for name,d in read('sample').items():
    a=d['samples']
    c=total(a)
    if len(a)==d['streams']:assert c['orig']==base[name]['value_bz2_bytes']
    rng=random.Random(42)
    def ratio(b,k):return 100*(sum(x[k] for x in b)/sum(x['orig'] for x in b)-1)
    ci=sorted(ratio(rng.choices(a,k=len(a)),'shuffle') for _ in range(1000))
    A.append([name,f"{len(a)}/{d['streams']}",c['n'],*[100*c[k]/max(1,c[v]) for k,v in zip('modal dec4 f32 same recent back step'.split(),'pairs n n pairs changes changes changes'.split())]])
    if name not in streams:continue
    o,h,r=[total(x[k] for x in streams[name]) for k in ['orig','shuffle','runs']]
    assert o['bytes']==c['orig'] and h['bytes']==c['shuffle']
    B.append([name,c['orig'],ratio(a,'shuffle'),f"{ci[25]:.1f}~{ci[974]:.1f}",100*(r['bytes']/c['orig']-1),*[ratio(a,k) for k in ['b8','b64','sort']]])
    def zero(x):return 100*x['zero']/(x['zero']+x['nonzero'])
    diff=h['bytes']-o['bytes']
    nz=(h['nonzeroBits']-o['nonzeroBits'])/8
    z=(h['zeroBits']-o['zeroBits'])/8
    C.append([name,zero(o),zero(h),diff,nz,z,diff-nz-z])
    if name in dist:
        v=total(dist[name])
        D.append([name,*[100*v[k+t]/max(1,v[k]) for t in ['Near','Prefix','Suffix'] for k in ['orig','shuffle']]])
lines=table('读数行为（%）','面板|流|点|主间隔|四位|F32|不变|近16|回跳|等步',A)+table('值流相对原序变化（%）','面板|原序 B|乱序|流重采样区间|保驻留|保8|保64|排序',B)+table('乱序增量拆账（B）','面板|原 MTF 零率 %|乱 MTF 零率 %|增加|非零码|零游程码|其余',C)+table('变化时相似度（%，相邻两列为原序和乱序）','面板|近邻|乱|首两位|乱|尾两位|乱',D)
(here/'tables.md').write_text('\n'.join(lines),encoding='utf8')
print('\n'.join(lines))
