from pathlib import Path
import subprocess as sp,os,json,tempfile,sys
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
l=w/'tsdbv2/testdata/research/studies/layout_cost_20261225'
sys.path.insert(0,str(l))
import run as r
os.environ.update(GOMAXPROCS='4',CGO_ENABLED='0')
c=Path('tsdb/columncodec').resolve()
if 'build' in sys.argv:
 for label in 'ABC':
  changes={}
  if label=='A':
   for f in ['frame_ticks.go','frame_ticks_merge.go','frame_ticks_decode.go']:
    path=w/('base_'+f)
    path.write_bytes(sp.check_output(['git','show','767df80:tsdb/columncodec/'+f]))
    changes[str(c/f)]=str(path)
   changes[str(c/'tick_set.go')]=''
  elif label=='B':
   changes[str(c/'tick_set.go')]=str(d/'prior.go.txt')
  opt=c.parent/'engine/options.go'
  (w/'fold.go').write_text(opt.read_text().replace('o.maxParts = 32','o.maxParts = 1'))
  changes[str(opt)]=str(w/'fold.go')
  m=w/('cost'+label+'.json')
  m.write_text(json.dumps(dict(Replace=changes)))
  src=(l/'main.go').read_text().replace('/tsdbv2','/tsdb').replace('MaxParts: 1,','').replace('f, e := os.Open(path)','if os.Getenv("HOUR")=="1"{opts.PartitionInterval=time.Hour}; f, e := os.Open(path)')
  (w/'cost.go').write_text(src)
  sp.run(['go','build','-overlay',m,'-o',w/('cost'+label+'.exe'),w/'cost.go'],check=True)
 sys.exit()
for name in sys.argv[1:]:
 path=w/(name+'.bin')
 os.environ['HOUR']='0' if name in ['field-20m','bdg-2017'] else '1'
 for label in ('ACBBCA' if os.environ['HOUR']=='0' else 'AC'):
  with tempfile.TemporaryDirectory(dir=w) as td:
   root=Path(td)/'db'
   a=dict(name=name,label=label)
   for mode in ['write','query','check']:
    a[mode]=json.loads(sp.check_output([w/('cost'+label+'.exe'),mode,path,root]))
   files=r.inventory(root)
   a['bytes'],a['disk'],a['wal']=[sum(z[i] for k,z in files.items() if ('/wal/' in k)==wal) for i,wal in [(0,False),(1,False),(0,True)]]
   assert a['check']['parts']==a['check']['partitions']
   print(name,label,a['bytes'],a['write']['cpu'],a['query']['short'],flush=True)
   with (d/'results.jsonl').open('a') as f:f.write(json.dumps(a)+'\n')
