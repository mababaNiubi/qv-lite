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
out=['# 整组排列直接编号','']
for file in ['sample','rectfinal']:
 a=read(file)
 old=list(csv.DictReader((here.parent/'path_constraints_20261224'/(file+'.csv')).open()))
 assert len(a)==len(old)
 for x,y in zip(a,old):
    assert x['name']==y['name'] and x['id']==y['id'] and x['tree']==y['both'] and x['dual']==y['dual']
 g=group(a);rows=[]
 for k,rs in g.items():
    if file=='sample' and '留出' in k:continue
    def t(z):return total(rs,z)
    rows.append([k,t('n'),t('blocks'),t('raw4'),t('raw5'),*[t(z) for z in ['flat','window']],*[round(t(z)/t('n'),4) for z in ('tree','flat','window','dual')],round(100*(t('flat')/t('tree')-1),2),round(100*(t('window')/t('tree')-1),2),round(8*(t('flat')-t('window'))/t('n'),4)])
 out+=table(file,'输入|点|块|A4原样|A5原样|A4 B|A5 B|A3 B/点|A4|A5|旧整数|A4比A3 %|A5比A3 %|加窗省 bit/点',rows)
 if file=='sample':
    rows=[]
    for k in ['field','bdg']:
        for m in ['far','huge']:
            vals=[]
            for c in ('tree','flat','window'):
                v=sorted(int(x[c])-int(y[c]) for x,y in zip(g[k+'-'+m],g[k+'-same']))
                vals.extend([median(v),v[(len(v)*95-1)//100],max(v)])
            rows.append([k,m,*vals])
    out+=table('单点突变块长增量 B','输入|扰动|A3 中位|P95|最大|A4 中位|P95|最大|A5 中位|P95|最大',rows)
if (here/'bench.csv').exists():
 rows=[]
 for k,rs in group(read('bench')).items():
    def v(m,z='ns'):return [float(r[z]) for r in rs if int(r['mode'])==m]
    assert len(rs)==28
    rows.append([k,*[round(median(v(i)),2) for i in range(7)],*[round(median(100*(x/y-1) for x,y in zip(v(i),v(1))),2) for i in [2,3]],*[median(v(i,'alloc')) for i in [2,3]]])
 out+=table('内存计时 ns/点，四轮中位','输入|整数写|A3写|A4写|A5写|A3读|A4读|A5读|A4写较A3 %|A5写较A3 %|A4写分配/块|A5写分配/块',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
rows=[]
src=group(read('sample'))
for r in read('price'):
 k,j=r['name'].split('-')
 a=src[k+('-shuffle' if j=='1' else '')];n=total(a,'n')
 assert n==int(r['n'])
 plain=float(r['plain']);tree=float(r['tree'])
 gain=float(r['gain64'])-float(r['side64'])
 delta=8*(total(a,'flat')-total(a,'tree'))
 delta5=8*(total(a,'window')-total(a,'tree'))
 rows.append([r['name'],*[round(x/n,4) for x in (plain-tree,delta-(plain-tree),gain,plain-tree-gain,delta5-(plain-tree-gain),delta5)]])
out+=table('排列差额拆账，0 原序，1 乱序，bit/点','输入|A4集合比A3|A4额外开销|64窗净省估算|A5集合比A3|A5额外开销|A5实付比A3',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
