from pathlib import Path
import csv,json,struct,statistics
from collections import defaultdict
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
out=['# 单整数编码对照','']
for file in ('final','rectfinal','rectguard'):
 groups=defaultdict(list)
 for r in read(file):
    name=r['name']
    if name.startswith('generated-'): name='新增60组' if int(name[-1])>=3 else '原60组'
    groups[name].append(r)
    if name in names and names[name][int(r['id'])] not in used:groups[name+'剔除同名'].append(r)
 rows=[]
 for name,rs in groups.items():
    vals=[sum(int(r[k]) for r in rs) for k in 'n blocks joint base dual new worse'.split()]
    rows.append([name,*vals,round(100*(vals[5]/vals[4]-1),3)])
 out+=table(file,'输入|点|块|单整数块|基础 B|双流 B|新版 B|变大块|较双流 %',rows)
for file in ('timing','recttime','fusetime'):
 groups=defaultdict(list)
 for r in read(file):groups[r['panel']].append(r)
 rows=[]
 for name,rs in groups.items():
    v=[[float(r['ns']) for r in rs if int(r['mode'])==i] for i in range(3)]
    med=statistics.median
    rows.append([name,rs[0]['joint']+'/'+rs[0]['blocks'],*[round(med(x),2) for x in v],*[round(med(100*(a/b-1) for a,b in zip(v[2],x)),2) for x in v[:2]],*[round(int(r['bytes'])/int(r['points']),4) for r in rs[:3]]])
 out+=table(file,'输入|命中|基础 ns/点|双流|新版|较基础 %|较双流 %|基础 B/点|双流|新版',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')

