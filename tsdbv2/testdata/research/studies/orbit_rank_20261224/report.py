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
rows=[];detail=[]
old=group(list(csv.DictReader((here.parent/'joint_levels_20261224/fusefinal.csv').open())))
for k,rs in group(read('rectfinal')).items():
 def t(key):return total(rs,key)
 if k in old:assert t('dual')==total(old[k],'dual') and t('n')==total(old[k],'n')
 assert t('dual')-t('optional')==t('cycleGain')
 rows.append([k,*[t(key) for key in 'n blocks const cycle cyclepts raw total dual optional cycleGain win'.split()],round(t('total')/t('n'),4)])
 if t('cycle'):detail.append([k,*[t(key) for key in 'global local bitmap template index ideal'.split()]])
out=table('实际值块','输入|点|块|常量|循环|循环点|原样|独立 B|旧版 B|择短 B|最多省 B|赢块|独立 B/点',rows)+table('仅非常量循环','输入|全局秩|局部秩|位图|模板 B|切换 B|全局定长秩 B',detail)
rows=[]
for k,rs in group(read('bench')).items():
 v=[[float(r['nspt']) for r in rs if int(r['mode'])==m] for m in range(3)]
 rows.append([k,*[round(statistics.median(x),2) for x in v],round(statistics.median(100*(b/a-1) for a,b in zip(v[0],v[2])),2)])
out+=table('单线程编码中位数 ns/点','输入|旧版|独立含原样|旧版加检测择短|同轮开销 %',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')

