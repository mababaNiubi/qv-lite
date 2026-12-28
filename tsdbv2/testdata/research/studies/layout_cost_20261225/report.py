from pathlib import Path
from statistics import median
from collections import defaultdict
import json,sys
h=Path(__file__).resolve().parent
rows=defaultdict(dict)
for line in (h/'final.jsonl').read_text().splitlines():
    x=json.loads(line)
    c=x['check']
    assert c['partitions']==x['query']['parts']==c['parts']==sum(k.endswith('.qvp') for k in x['files'])
    assert c['visible']==x['write']['n']
    for i,k in enumerate(['bytes','disk']):
        assert x[k]==sum(f[i] for name,f in x['files'].items() if '/wal/' not in name)
    row=rows[x['panel']].setdefault(x['r'],{})
    assert x['v'] not in row
    row[x['v']]=x
vs=['v2','fused','cost']
panels={}
for p,rs in rows.items():
    if not all(len(r)==3 for r in rs.values()):continue
    for k in ('short','long','moving'):
        assert len({x['query'][k][2] for r in rs.values() for x in r.values()})==1
    panels[p]=list(rs.values())
if '--check' in sys.argv:
    assert len(panels)==13
    assert all(len(rs)==(3 if p in ['field','bdg','hourly-strict','hourly-mixed'] else 2) for p,rs in panels.items())
def med(rs,fn,v):
    return median(fn(r[v]) for r in rs)
size=lambda x:x['bytes']
n=lambda x:x['check']['visible']
wall=lambda x:x['write']['seconds']
cpu=lambda x:x['write']['cpu']
def pct(rs,fn,v):
    return median(fn(r['cost'])/fn(r[v])-1 for r in rs)
def table(title,cols):
    print('\n## '+title+'\n')
    print('|面板|'+'|'.join(label for label,fn,f in cols)+'|')
    print('|---'+'|---:'*len(cols)+'|')
    for p,rs in panels.items():
        a=[p]
        for label,fn,f in cols:
            if f.startswith('%'):a.append(f'{pct(rs,fn,f[1:]):+.1%}')
            elif f=='=':a.append(str(int(fn(rs[0]['v2']))))
            else:a.append(' / '.join(format(med(rs,fn,v),f) for v in vs))
        print('|'+'|'.join(a)+'|')
print('# 三方同机实测\n\n每格依次为 V2 / 上一轮融合版 / 成本选择版。各指标分别取中位。百分比先按同轮计算新版除以对照减一，再取中位，故与中位数直接相除可能不同。')
table('整库',[('点数',n,'='),('分区',lambda x:x['check']['parts'],'='),('文件长度 B',size,'.0f'),('对 V2',size,'%v2'),('对融合版',size,'%fused'),('B/点',lambda x:size(x)/n(x),'.3f'),('分配 B',lambda x:x['disk'],'.0f')])
table('写入',[('耗时 s',wall,'.3f'),('对 V2',wall,'%v2'),('对融合版',wall,'%fused'),('CPU s',cpu,'.3f'),('写峰值 MiB',lambda x:x['write']['peak']/2**20,'.1f'),('查峰值 MiB',lambda x:x['query']['peak']/2**20,'.1f')])
for key,title in [('short','固定短窗'),('moving','多位置短窗'),('long','整线')]:
    t=lambda x:x['query'][key][0]/1000
    table(title+'，微秒',[('P50',t,'.1f'),('对 V2',t,'%v2'),('对融合版',t,'%fused'),('P95',lambda x:x['query'][key][1]/1000,'.1f'),('平均点数',lambda x:x['query'][key][2]/512,'.1f')])
table('运行时抽样最大长度，MiB',[(k,lambda x,i=i:x['sample_max'][i]/2**20,'.3f') for i,k in enumerate(['WAL','含旧代的 QVP','其他文件'])])
print('\n## 大面板逐轮变化\n')
for p in ['field','bdg','hourly-strict','hourly-mixed']:
    if p not in panels:continue
    for label,fn in [('写入',wall),('CPU',cpu),('固定窗',lambda x:x['query']['short'][0]),('多位置',lambda x:x['query']['moving'][0]),('整线',lambda x:x['query']['long'][0])]:
        for v in vs[:2]:
            print(f"- {p} {label} 对 {v} "+'、'.join(f'{pct([r],fn,v):+.1%}' for r in panels[p]))
real=[rs for p,rs in panels.items() if p not in ('mixed','edge')]
a,b,c=[sum(med(rs,size,v) for rs in real) for v in vs]
if a!=b:print(f'\n实测库合计 {a:,.0f} / {b:,.0f} / {c:,.0f} B，较原版 {c/a-1:+.1%}，保留融合版 净节省的 {(a-c)/(a-b):.1%}。')

