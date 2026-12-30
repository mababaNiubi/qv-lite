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
 for label in 'AB':
  # Keep both benchmark headers at the pre-version-bump marker.
  fmt=w/'phase1_header.go'
  fmt.write_bytes(sp.check_output(['git','show','767df80:tsdb/qvp/part_format.go']))
  changes={str(c.parent/'qvp/part_format.go'):str(fmt)}
  if label=='A':
   for f in ['frame_ticks.go','frame_ticks_merge.go','frame_ticks_decode.go']:
    path=w/('base_'+f)
    path.write_bytes(sp.check_output(['git','show','767df80:tsdb/columncodec/'+f]))
    changes[str(c/f)]=str(path)
   changes[str(c/'tick_set.go')]=''
  opt=c.parent/'engine/options.go'
  (w/'fold.go').write_text(opt.read_text().replace('o.maxParts = 32','o.maxParts = 1'))
  changes[str(opt)]=str(w/'fold.go')
  m=w/('phase1'+label+'.json')
  m.write_text(json.dumps(dict(Replace=changes)))
  src=(l/'main.go').read_text().replace('/tsdbv2','/tsdb').replace('MaxParts: 1,','').replace('f, e := os.Open(path)','if os.Getenv("HOUR")=="1"{opts.PartitionInterval=time.Hour}; f, e := os.Open(path)')
  (w/'phase1.go').write_text(src)
  sp.run(['go','build','-overlay',m,'-o',w/('phase1'+label+'.exe'),w/'phase1.go'],check=True)
 sys.exit()
for name in sys.argv[1:]:
 path=w/(name+'.bin')
 os.environ['HOUR']='0' if name in ['field-20m','bdg-2017'] else '1'
 for label in ('ABBA' if os.environ['HOUR']=='0' else 'AB'):
  with tempfile.TemporaryDirectory(dir=w) as td:
   root=Path(td)/'db'
   a=dict(name=name,label=label)
   for mode in ['write','query','check']:
    a[mode]=json.loads(sp.check_output([w/('phase1'+label+'.exe'),mode,path,root]))
   files=r.inventory(root)
   a['bytes'],a['disk'],a['wal']=[sum(z[i] for k,z in files.items() if ('/wal/' in k)==wal) for i,wal in [(0,False),(1,False),(0,True)]]
   assert a['check']['parts']==a['check']['partitions']
   print(name,label,a['bytes'],a['write']['cpu'],a['query']['short'],flush=True)
   with (d/'results.jsonl').open('a') as f:f.write(json.dumps(a)+'\n')
