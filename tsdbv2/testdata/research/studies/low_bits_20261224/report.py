from pathlib import Path
import csv,json,struct,statistics,random
from collections import Counter,defaultdict
here=Path(__file__).resolve().parent
def read(k):
 with (here/(k+'.csv')).open() as f:return list(csv.DictReader(f))
def table(title,head,rows):
 return ['## '+title,'','|'+head+'|','|'+'---|'*(head.count('|')+1)]+['|'+'|'.join(str(v) for v in row)+'|' for row in rows]+['']
def pct(a,b):return round(100*a/b,2) if b else '-'
def tags(path):
 with open(path,'rb') as f:
    magic,n,N=struct.unpack('<4sIQ',f.read(16))
    assert magic==b'PAN1'
    return [f.read(int.from_bytes(f.read(2),'little')) for _ in range(n)]
names={}
used=set()
for name in ('field','bdg'):
 meta=json.loads((here.parent/'block_values_20261224'/(name+'.json')).read_bytes())
 names[name]=tags(meta['path'])
 used.update(names[name][i] for g in meta['groups'] for i in g['ids'])
names['bdg2016q1']=tags('bin/audit/v2spike/clock-steps-v5/sustained/panels/bdg-2016-q1.bin')
print('train names',len(used),'common',len(set(names['field'])&set(names['bdg'])))
a=defaultdict(Counter);strict=defaultdict(list)
for f,r in zip(read('final'),read('guarded'),strict=True):
    assert all(f[k]==r[k] for k in f if k!='tried')
for r in read('guarded')+read('extra'):
 n=r['panel'];kind=r['part']
 v=Counter({k:int(d) for k,d in r.items() if k not in ('panel','part','id')})
 a[n].update(v)
 if n in names:
    if kind in ('train','holdout'):a[n+'.'+kind].update(v)
    if names[n][int(r['id'])] not in used:
        a[n+'.strict'].update(v)
        strict[n].append((v['old'],v['new']))
A=[];B=[];C=[];D=[];E=[]
for n,v in a.items():
 N=v['points'];diff=v['old']-v['new'];low=v['low0']-v['low1']
 A.append([n,N,v['tried'],v['chosen'],v['blocks'],v['old'],v['new'],round(v['new']/N,5),pct(diff,v['old'])])
 if n in names or n=='all-five':
    B.append([n,v['low0'],v['low1'],pct(low,v['low0']),v['width1']-v['width0'],low-diff-(v['width1']-v['width0']),diff,round(8*diff/N,4)])
for n,g in strict.items():
 rng=random.Random(851)
 def gain(d):
    x,y=map(sum,zip(*d));return pct(x-y,x)
 dist=sorted(gain(rng.choices(g,k=len(g))) for _ in range(1000))
 C.append([n,len(g),sum(x>y for x,y in g),gain(g),dist[25],dist[974],pct(sum(sorted([x-y for x,y in g])[-10:]),sum(x-y for x,y in g))])
for n in ('field','bdg'):
 rows=[r for r in read('probe') if r['name']==n]
 def rate(d,k):return round(sum(float(r[k]) for r in d)/sum(int(r['n']) for r in d),4)
 rng=random.Random(44)
 ci=sorted(rate(rng.choices(rows,k=len(rows)),'width') for i in range(1000))
 E.append([n,*[rate(rows,k) for k in ('low','sign','bottom','top','middle','kt','width','history','seen','repeat')],ci[25],ci[974]])
g=defaultdict(list)
for r in read('checked'):g[r['name']].append((float(r['oldNs']),float(r['newNs'])))
for n,v in g.items():
 ratios=[(y/x-1)*100 for x,y in v]
 D.append([n,*[round(statistics.median(x),2) for x in zip(*v)],round(statistics.median(ratios),2),round(min(ratios),2),round(max(ratios),2)])
lines=table('选型样本 bit/点','面板|低位|符号|幅度最低三位|其余顶部两位|中间|按位号省|按宽与位号省|历史省|旧值命中涉及|旧变化命中涉及|按宽下界|按宽上界',E)+table('实际独立值块','面板|点|试算块|采用块|总块|原 B|新 B|新 B/点|净省 %',A)+table('字节拆账','面板|原低位 B|新低位 B|低位降 %|宽度流多 B|其他多 B|净省 B|净省 bit/点',B)+table('跨面板排除同名选型线后的留出','面板|线数|受益线数|净省 %|重采样下界|上界|前十线贡献 %',C)+table('单线程交错编码','面板|原中位 ns/点|新中位 ns/点|配对耗时差中位 %|最小 %|最大 %',D)
(here/'tables.md').write_text('\n'.join(lines),encoding='utf8')
