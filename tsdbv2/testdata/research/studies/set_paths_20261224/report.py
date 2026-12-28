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
prev=group(list(csv.DictReader((here.parent/'orbit_rank_20261224/rectfinal.csv').open())))
assert read('rectfinal')[-1]['name']=='test-walk'
for k,rs in group(read('rectfinal')).items():
 def t(key):return total(rs,key)
 def pt(key):return round(sum(float(r[key]) for r in rs)/t('n'),4)
 if k in old:assert t('dual')==total(old[k],'dual') and t('n')==total(old[k],'n')
 assert t('n')==total(prev[k],'n') and t('dual')==total(prev[k],'dual')
 rows.append([k,t('n'),t('blocks'),t('raw'),t('wins'),t('bytes'),t('dual'),pt('bytes'),pt('dual'),round(100*(t('bytes')/t('dual')-1),2)])
 head=14*t('blocks')/t('n')
 ideal=head+sum(sum(float(r[key]) for r in rs)/t('n') for key in ['domain','cuts','counts','order'])
 detail.append([k,pt('states'),pt('runs'),round(head,4),*[pt(key) for key in ['domain','cuts','counts','order']],round(ideal,4),round(pt('bytes')-ideal,4),total(prev[k],'total')])
out=table('独立值块实编，旧版为 low_bits','输入|点|块|原样块|赢块|集合 B|旧版 B|集合 B/点|旧版 B/点|变化 %',rows)+table('成本归因，头及各项为 B/点，最后一列为字节','输入|状态/点|段/点|头|支持集|边界|次数|排列|模型对数合计|实付减估算|前轮循环 B',detail)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
rows=[]
for name,rs in group(read('shock')).items():
 if name not in names:continue
 for m in (1,2):
    assert len(rs)%3==0
    stats=[]
    for key in ('bytes','domain'):
        v=sorted(float(rs[i+m][key])-float(rs[i][key]) for i in range(0,len(rs),3))
        stats.extend([round(statistics.median(v),2),round(v[(95*len(v)-1)//100],2),round(max(v),2)])
    rows.append([name,m,len(v),*stats,sum(int(r['raw']) for r in rs[m::3])])
out+=table('单点扰动的块长增量，单位 B','输入|扰动|块|实付中位|P95|最大|支持集对数中位|P95|最大|扰动后原样',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')

rows=[]
for k,rs in group(read('bench')).items():
 r=rs[0];n=int(r['n'])
 values=[int(r[key])/8/n for key in ('domain','cuts','counts','order')]
 rows.append([k,n,*[round(x,4) for x in values],round(int(r['bytes'])/n-sum(values),4),*[statistics.median(float(a[key]) for a in rs) for key in ('dual','enc','dec')]])
out+=table('真实负载 B/点和轮换计时中位数 ns/点，field 和 BDG 取旧样本','输入|点|支持集|边界|次数|排列|头和补位|旧版编码|集合编码|集合解码',rows)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
