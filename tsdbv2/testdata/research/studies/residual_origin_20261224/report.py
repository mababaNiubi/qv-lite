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
groups=defaultdict(list)
for r in read('rectfinal'):
 name=r['name']
 if name.startswith('generated'):name='generated120'
 groups[name].append(r)
 if name in names and names[name][int(r['id'])] not in used:groups[name+'留出'].append(r)
a=[];b=[];c=[]
old=defaultdict(int)
for r in csv.DictReader((here.parent/'joint_levels_20261224/fusefinal.csv').open()):
 old['generated120' if r['name'].startswith('generated') else r['name']]+=int(r['dual'])
for k,rs in groups.items():
 def total(key):return sum(int(r[key]) for r in rs)
 def cost(key):return sum(int(r['eBytes']) for r in rs if int(r[key]))
 a.append([k,len(rs),*[total(x) for x in 'n nz within large'.split()],total('nz')-total('within')-total('large'),total('carry'),total('wrong')])
 b.append([k,len(rs),*[total(x) for x in 'zero phase refit alias absolute pair conflict exactPrev'.split()]])
 c.append([k,old[k] or '-',total('bytes'),total('repair'),total('eBytes'),cost('zero'),cost('phase'),cost('refit'),cost('exactPrev')])
out=table('非零余差按点计','输入|双流块|点|非零|同档移动|跨档大于1|跨档±1|非零进位命中|进位预测全部错点',a)+table('整块判据','输入|双流块|原进位全对|调相位|再调步长|累计档多值|绝对档多值|档对冲突|加前q冲突|加前原始位型冲突',b)+table('实际字节及命中块覆盖的余差流毛字节','输入|全部值块|双流块|其中浮点修复|余差流|原进位|调相位|再调步长|前原始位型冲突块',c)
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')
