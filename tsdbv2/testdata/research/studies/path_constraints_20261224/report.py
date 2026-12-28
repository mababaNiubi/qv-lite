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
sample=read('sample')
a=group(sample)
out=['# 两项集合约束的实测','']
def tab(src,title):
 rows=[]
 for name,rs in src.items():
    def t(k):return total(rs,k)
    def ratio(k):return round(t(k)/t('n'),4)
    rows.append([name,t('n'),t('blocks'),t('raw'),*[ratio(k) for k in ['base','set','order','both','dual']],t('both'),round(100*(t('both')/t('base')-1),2),round(100*(t('both')/t('dual')-1),2)])
 return table(title,'输入|点|块|原样|原集合|限取值|限排列|两者|旧整数|两者 B|较原集合 %|较旧整数 %',rows)
out+=tab({k:v for k,v in a.items() if '留出' not in k},'样本四路实编，除总字节和百分比外，各编码为 B/点')
rows=[]
for name in ('field','bdg'):
 base={r['id']:r for r in a[name+'-same']}
 for m in ('far','huge'):
    def delta(k):
        seq=sorted(int(r[k])-int(base[r['id']][k]) for r in a[name+'-'+m])
        return [median(seq),seq[(len(seq)*95-1)//100],max(seq)]
    rows.append([name,m,len(base),*delta('both'),*delta('dual')])
out+=table('满块中间点替换的字节增量','样本|类型|块|联合中位|P95|最大|旧整数中位|P95|最大',rows)
full=read('rectfinal')
assert full[-1]['name']=='test-walk'
prev=read_prev=list(csv.DictReader((here.parent/'set_paths_20261224/rectfinal.csv').open()))
def keyed(rs):return {(r['name'],r['id']):r for r in rs}
old=keyed(prev)
assert len(old)==len(prev)==len(full)
for k,r in keyed(full).items():
 assert all(r[u]==old[k][v] for u,v in [('n','n'),('base','bytes'),('dual','dual')]),(k,r,old[k])
groups=group(full)
out+=tab(groups,'全量联合实编，两个单开关按独立位数计费，单位 B/点')
rows=[]
for k,rs in list(groups.items())+[(k,a[k]) for k in ('field-shuffle','bdg-shuffle')]:
 def t(key):return total(rs,key)
 rows.append([k,t('sets'),t('nodes'),*[round(t(c)/t('n'),4) for c in ['saveSet','saveOrder','domain','perm']]])
out+=table('位数归因，回退前含约束开销，bit/点','样本|启用周期类块|启用聚集节点|取值节省|排列节省|取值实付|排列实付',rows)
if (here/'bench.csv').exists():
 rows=[]
 for k,rs in group(read('bench')).items():
    rows.append([k,*[median(float(r[z]) for r in rs) for z in ('dual','enc','dec')]])
 out+=table('单线程三轮中位数，ns/点','输入|旧整数编码|联合编码|联合解码',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
rows=[]
for k,rs in group(read('ab')).items():
 vals=[[float(r['nspt']) for r in rs if int(r['mode'])==m] for m in range(4)]
 rows.append([k,*[round(median(x),2) for x in vals],round(median(100*(b/a-1) for a,b in zip(vals[0],vals[3])),2)])
out+=table('选型样本四轮同进程编码中位数 ns/点','输入|原集合|限取值|限排列|联合|同轮联合开销 %',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
