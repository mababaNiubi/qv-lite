import json,gzip
from pathlib import Path
d=Path(__file__).resolve().parent/'check'
for n in ('field','bdg'):
 p=d/(n+'.events')
 if not p.exists() and not Path(str(p)+'.gz').exists():continue
 raw=p.read_bytes() if p.exists() else gzip.decompress(Path(str(p)+'.gz').read_bytes())
 phases={}
 for s in raw.decode().splitlines():
  if s.startswith('@'):
   ph=s.split()[1];L=phases[ph]=[];continue
  *v,fresh=s.split();a,b,f,g,sid,c,z,io=map(int,v)
  if fresh=='true':L.append([(a,b,f),io,{}])
  L[-1][2][a,b,g,sid]=z
 rows=[]
 for x in map(json.loads,(d/(n+'.jsonl')).read_text().splitlines()):
  ph=x['phase'];L=phases[ph]
  if ph in ('cold','sweep','line','warm','parallel','mixedHot'):seen={}
  if ph=='mixedHot':continue
  if ph=="parallel":L=L[:x["counts"][3]+x["counts"][5]] # exclude next phase warmup
  total=save=one=multi=0
  for k,io,gs in L:
   total+=io
   if not min(gs.values()):continue
   if all(g in seen for g in gs):
    save+=io
    if len(gs)==1:one+=io
   elif len(gs)>1:multi+=io
   seen.update(gs)
  assert total==x['counts'][0],(ph,total,x)
  rows.append([ph,total,save,one,multi,sum(seen.values()),len(seen)])
  if ph in ('parallel','slide','sweep2','line2'):print(n,rows[-1])
 if len(rows)==14:
  (d/(n+'.shadow.json')).write_text(json.dumps(rows,indent=1))
  if p.exists():
   Path(str(p)+'.gz').write_bytes(gzip.compress(raw));p.unlink()

