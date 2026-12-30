import sys,os,json,subprocess as sp,tempfile
from pathlib import Path
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
l=w/'tsdbv2/testdata/research/studies/layout_cost_20261225'
sys.path.insert(0,str(l))
import run as r
r.c=Path('tsdb/columncodec').resolve()
os.environ.update(GOMAXPROCS='4',CGO_ENABLED='0')
fold='fold' in sys.argv
if fold:sys.argv.remove('fold')
if 'build' in sys.argv:
 src=(l/'main.go').read_text().replace('/tsdbv2','/tsdb').replace('MaxParts: 1,','').replace('31 * 24 * time.Hour',('31*24*time.Hour' if 'month' in sys.argv else 'time.Hour'))
 (w/'main.go').write_text(src)
 exec((l/'run.py').read_text().split('def build(tmp,v):')[1].split("    subprocess.run(['go','build'")[0].join(['def build(tmp,v):','']).replace('/tsdbv2/internal/','/tsdb/'),r.__dict__)
 r.build(w,'budget')
 rep=json.loads((w/'map.json').read_text())['Replace']
 rep={k:v for k,v in rep.items() if r.c in Path(k).parents and not k.endswith('range_ib.go')}
 f=w/'dense_decode.go'
 code=f.read_text().replace('switch mode(r.data[0]) {','''if kind==Float64 && r.data[0]>=128 && r.data[0]<240 && lo<hi {
 tag:=r.byte();if !ib.Window(tag,r.take(len(r.data)),len(tile),lo,tile[lo:hi]){r.bad=true};return
 }
 if kind==Float64 && r.data[0]==241 {
 if len(r.data)<3{r.bad=true;return};if lo==hi{lo=0;hi=len(tile)}; size:=int(r.data[1])+256*int(r.data[2]&127)
 if size<4||size>len(r.data)||!ib.Read(r.take(size),len(tile),lo,hi,tile[lo:hi]){r.bad=true};return
 }
 switch mode(r.data[0]) {''').replace('import (','import ("github.com/mababaNiubi/qv-lite/tsdb/columncodec/ib"\n')
 if not fold:code=code[:code.index('if kind==Float64 && r.data[0]>=128')]+code[code.index('if kind==Float64 && r.data[0]==241'):]
 f.write_text(code)
 for label in 'AB':
  m=w/(label+'.json')
  changes=dict(rep) if label=='B' else {}
  if fold:
   opt=Path('tsdb/engine/options.go').resolve()
   (w/'fold.go').write_text(opt.read_text().replace('o.maxParts = 32','o.maxParts = 1'))
   changes[str(opt)]=str(w/'fold.go')
  m.write_text(json.dumps(dict(Replace=changes)))
  sp.run(['go','build','-overlay',m,'-o',w/(label+'.exe'),w/'main.go'],check=True)
 sys.exit()

for name in sys.argv[1:]:
 path=w/(name+'.bin')
 if not path.exists():
  assert name in 'single short grid step fine noise near edge mixed'.split()
  if name in ('mixed','edge'):getattr(r,name)(path)
  else:
   import random,struct,math
   rng=random.Random(810291)
   m,n=(60000,1) if name=='single' else (60000,3) if name=='short' else (128,16384)
   with path.open('wb') as f:
    f.write(struct.pack('<4sIQ',b'PAN1',m,n*m))
    for i in range(m): f.write(struct.pack('<H5s',5,('%05d'%i).encode()))
    x=[0]*m
    for j in range(n):
     for i in range(m):
      x[i]+=rng.randrange(-20,21)
      v=x[i]/100
      if name=='near':v=math.nextafter(v,math.inf)
      if name=='noise':v=rng.random()
      if name=='step':v=(i+j)/10
      if name=='fine':v=x[i]/1000000
      f.write(struct.pack('<qId',1700000000000000000+j*100000000,i,v))
 for label in (('AB' if name=='field-20m' else 'BA') if fold else 'ABBA'):
  with tempfile.TemporaryDirectory(dir=w) as td:
   root=Path(td)/'db'
   a=dict(name=name,label=label)
   for mode in ['write','query','check']:
    a[mode]=json.loads(sp.check_output([w/(label+'.exe'),mode,path,root]))
   files=r.inventory(root)
   a['bytes'],a['disk'],a['wal']=[sum(z[i] for k,z in files.items() if ('/wal/' in k)==wal) for i,wal in [(0,False),(1,False),(0,True)]]
   print(name,label,a['bytes'],a['check'],flush=True)
   with (d/('fold.jsonl' if fold else 'results.jsonl')).open('a') as f:f.write(json.dumps(a)+'\n')
