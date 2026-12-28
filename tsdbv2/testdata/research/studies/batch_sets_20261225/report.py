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
def group(rs):
 g=defaultdict(list)
 for r in rs:
    nm=r['name']
    if nm.startswith('generated-'):nm='generated120'
    g[nm].append(r)
    if "id" in r and nm in names and names[nm][int(r['id'])] not in used:g[nm+'留出'].append(r)
 return g
def total(a,k):return sum(int(r[k]) for r in a)
from statistics import median
rows=[]
for f in ('sample','rectfinal'):
 raw=read('pool_'+f)
 scatter=read('scatter_'+f)
 assert len(raw)==len(scatter)
 for x,y in zip(raw,scatter):assert all(x[z]==y[z] for z in ('name','id','n','blocks','bytes'))
 prev=list(csv.DictReader((here.parent/'path_constraints_20261224'/(f+'.csv')).open()))
 assert len(raw)==len(prev)
 for a,b in zip(raw,prev):
    assert a['name']==b['name'] and a['id']==b['id'] and a['n']==b['n'] and a['bytes']==b['both']
 g=group(raw)
 for k,rs in g.items():
    t=lambda c:total(rs,c)
    rows.append([f,k,t('n'),t('blocks'),t('raw'),t('bytes'),*[round(t(c)/t('n'),5) for c in ['b3','g3','b4','g4']],round((t('g3')+t('g4'))/t('n'),5)])
out=table('A3 同码核对及附加排列约束单独探针，节省为 bit/点','批次|输入|点|块|原样块|字节|第四层原|第四层省|第五层原|第五层省|合计省',rows)
if (here/'bench.csv').exists():
 rows=[]
 for k,rs in group(read('bench')).items():
    def col(m,key):return [float(r[key]) for r in rs if int(r['mode'])==m]
    old=col(1,'nspt');fast=col(2,'nspt')
    assert len(fast)==3 and col(1,'bytes')==col(2,'bytes')
    rows.append([k,*[round(median(col(m,'nspt')),2) for m in range(3)],round(median(a/b for a,b in zip(old,fast)),2),*[median(col(m,v)) for v in ['allocations','allocBytes'] for m in (1,2)]])
 out+=table('三轮中位数，每点 ns 及每块分配','输入|旧整数|原集合|批量集合|配对倍速|原次数|新次数|原 B|新 B',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
rows=[]
for k,rs in group(read('bench2')).items():
 def col(m):return [float(r['nspt']) for r in rs if int(r['mode'])==m]
 a,b=col(2),col(3)
 assert len(a)==len(b)==4
 rows.append([k,*[round(median(col(m)),2) for m in range(4)],round(median(100*(y/x-1) for x,y in zip(a,b)),2),sum(y<x for x,y in zip(a,b))])
out+=table('第二轮四路对照，每点 ns','输入|整数|原集合|批量|交替写|交替写较批量 %|交替写更快轮数',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')

rows=[]
for k,rs in group(read('scatter_rectfinal')).items():
 rows.append([k,total(rs,'blocks'),total(rs,'tree'),total(rs,'bytes')])
out+=table('交替写路径全量验证','输入|块|状态数超过二的块|字节',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
