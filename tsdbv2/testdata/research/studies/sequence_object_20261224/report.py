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
    if nm in names and names[nm][int(r['id'])] not in used:g[nm+'留出'].append(r)
 return g
def total(a,k):return sum(int(r[k]) for r in a)
old=group(list(csv.DictReader((here.parent/'joint_levels_20261224/fusefinal.csv').open())))
def report(file):
 rows=[]
 for name,a in group(read(file)).items():
    n=total(a,'n')
    if not n:continue
    full=file=='rectfinal'
    if full: assert total(old[name],'n')==n
    rows.append([name,n,*[total(a,k) for k in ['blocks','unique','literal','A','B','C','rawC']],round(total(a,'litbits')/8/n,3),round(total(a,'C')/n,3),round(total(old[name],'dual')/n,3) if full else '-'])
 return table(file,'输入|点|块|首次|首次原位型|A 字节|B 字节|C 字节|C原块|首次标识 B/点|C B/点|旧双流 B/点',rows)
out=report('train')+report('shuffle')
assert 'generated-5,19,' in (here/'rectfinal.csv').read_text();out+=report('rectfinal')
(here/'tables.md').write_text('\n'.join(out),encoding='utf8')

