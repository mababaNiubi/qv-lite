from pathlib import Path
from statistics import median
import json,collections
h=Path(__file__).resolve().parent
rows=collections.defaultdict(list)
for name in ['final','cpu']:
    f=h/(name+'.jsonl')
    if not f.exists():continue
    for line in f.read_text().splitlines():
        x=json.loads(line)
        c=x['check']
        assert c['parts']==c['partitions']==x['query']['parts']==sum(k.endswith('.qvp') for k in x['files'])
        assert c['visible']==x['write']['n']
        assert x['bytes']==sum(v[0] for k,v in x['files'].items() if '/wal/' not in k)
        assert all(k.endswith(('.qvp','.wal','HEAD','TABLES','MANIFEST','SERIES','CATALOG')) for k in x['files'])
        assert x['query']['short'][0]>0 and x['query']['long'][0]>0
        rows[x['panel'],x['v']].append(x)
def table(title,header,metrics):
    print('\n## '+title+'\n')
    print('|面板|'+header+'|')
    print('|---'+'|---:'*len(metrics)+'|')
    for panel in dict.fromkeys(p for p,v in rows):
        a,b=rows[panel,'v2'],rows[panel,'ib']
        if len(a)!=len(b) or not a:continue
        assert len({tuple(x['query'][k][2] for k in ('short','long')) for x in a+b})==1
        def cell(key):
            func,fmt=key
            def calc(g):
                vals=[func(x) for x in g if func(x)!=None]
                return median(vals) if vals else None
            v,w=calc(a),calc(b)
            if v==None:return '—'
            if fmt=='%':return f'{(w/v-1)*100:+.1f}%'
            if fmt=='=':return str(int(v))
            return format(v,fmt)+' / '+format(w,fmt)
        print('|'+panel+'|'+'|'.join(map(cell,metrics))+'|')
print('# 整库实测\n\n每格为原版 V2 / 研究版。各列独立取跨轮中位数。变化按研究版除以 V2 减一计算。')
size=lambda x:x['bytes']
sec=lambda x:x['write']['seconds']
table('最终文件','轮数|可见点|分区|文件长度 B|变化|B/点|分配 B',[
(lambda x:len(rows[x['panel'],x['v']]),'='),(lambda x:x['check']['visible'],'='),(lambda x:x['check']['parts'],'='),(size,'.0f'),(size,'%'),(lambda x:size(x)/x['check']['visible'],'.3f'),(lambda x:x['disk'],'.0f')])
table('写入与进程内存','写入 s|耗时变化|百万点/s|写 CPU s|写峰值 MiB|查峰值 MiB|累计堆分配 MiB',[
(sec,'.3f'),(sec,'%'),(lambda x:x['write']['n']/sec(x)/1e6,'.2f'),(lambda x:x['write'].get('cpu'),'.3f'),(lambda x:x['write']['peak']/2**20,'.1f'),(lambda x:x['query']['peak']/2**20,'.1f'),(lambda x:x['write']['allocated']/2**20,'.1f')])
table('预热查询，微秒','短窗 P50|短窗 P95|整线 P50|整线 P95|平均整线点数',[(lambda x,k=k,i=i:x['query'][k][i]/1000,'.1f') for k in ['short','long'] for i in [0,1]]+[(lambda x:x['query']['long'][2]/512,'.1f')])
table('写入期间 50ms 抽样的最大文件长度和，MiB','WAL 目录|所有 QVP 含未回收代|其余文件',[(lambda x,i=i:x['sample_max'][i]/2**20,'.3f') for i in range(3)])
print('\n## 大面板各轮原始数据\n')
for (p,v),z in rows.items():
    if p not in ['field','bdg']:continue
    for x in z:
        w=x['write']
        print(f"- {p} {v} R{x['r']}，{size(x)} B，{sec(x):.3f}s，CPU {w.get('cpu','—')}，短窗/整线 P50 {x['query']['short'][0]/1000:.1f}/{x['query']['long'][0]/1000:.1f} µs")

print('\n## 同轮耗时比的中位变化\n')
for p in ['field','bdg']:
    a,b=rows[p,'v2'],rows[p,'ib']
    assert [x['r'] for x in a]==[x['r'] for x in b]
    for label,key in [('写入',sec),('短窗',lambda x:x['query']['short'][0]),('整线',lambda x:x['query']['long'][0])]:
        ratios=[key(y)/key(x)-1 for x,y in zip(a,b)]
        print(f"- {p} {label} {median(ratios):+.1%}，各轮 "+'、'.join(f'{x:+.1%}' for x in ratios))
panels={p for p,v in rows if p!='mixed'}
n=sum(rows[p,'v2'][0]['check']['visible'] for p in panels)
a,b=[sum(median(x['bytes'] for x in rows[p,v]) for p in panels) for v in ('v2','ib')]
print(f'\n11 份独立实测库的中位长度之和，{n:,} 点，{a:,.0f} / {b:,.0f} B，{b/a-1:+.1%}。按体积加权，大面板主导，不能代表新数据。')
