from pathlib import Path
import os,sys,json,tempfile,subprocess as sp
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import b,a,q
def build(t,v):
 b.build(t,'budget')
 mp=t/'map.json';m=json.loads(mp.read_text()) if v!='v2' else {'Replace':{}}
 for n,edits in {
 'part_writer.go':[('package engine','package engine\nimport "sync/atomic"\n'),('pw.g.AddRawValues','Pass.Add(int64(len(ts)));pw.g.AddRawValues'),('if err := pw.g.AddWords','First.Add(int64(len(ts)));if err := pw.g.AddWords')],
 'part_merge_rows.go':[('err = o.w.g.AddWords','Again.Add(int64(len(o.TS)));err = o.w.g.AddWords'),('if strictNonOverlap {','for _,x:=range active{if strictNonOverlap{Sep.Add(int64(x.rows))}else{Mix.Add(int64(x.rows))}};if strictNonOverlap {')]
 }.items():
  f=b.c.parent/'engine'/n;s=f.read_text(encoding='utf8')
  for k,y in edits:assert k in s;s=s.replace(k,y,1)
  if n=='part_writer.go':s+='\nvar First,Again,Pass,Sep,Mix atomic.Int64\n'
  (t/n).write_text(s,encoding='utf8');m['Replace'][str(f)]=str(t/n)
 mp.write_text(json.dumps(m))
 s=q.replace('128 << 20','64 << 20' if v=='early' else '128 << 20').replace('"io"','"io";"runtime/pprof";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"')
 s=s.replace('baseCPU := cpu()', '''if mode=="write"{file,e:=os.Create(os.Args[4]);ck(e);defer file.Close();ck(pprof.StartCPUProfile(file));defer pprof.StopCPUProfile()}
 baseCPU := cpu()''').replace('start := ticks()\n\tif mode == "write"', '''start := ticks()
 snap:=func(k string){m[k]=[]any{float64(ticks()-start)/float64(freq),cpu()-baseCPU,engine.First.Load(),engine.Again.Load(),engine.Pass.Load(),engine.Sep.Load(),engine.Mix.Load()}}
 if mode == "write"''').replace('ck(d.Flush("m"))','snap("input");ck(d.Flush("m"));snap("flush")').replace('ck(d.Sync())','ck(d.Sync());snap("sync")').replace('m["seconds"] =','snap("end");m["seconds"] =')
 f=h/'temp.go';f.write_text(s)
 try:sp.run(['go','build','-overlay',mp,'-o',t/(v+'.exe'),f],check=True)
 finally:f.unlink()
def run(t,n,v):
 exe=t/(v+'.exe');root=t/(n+v);pf=t/'cpu.prof'
 def call(k):return json.loads(sp.check_output([exe,k,a.path(n),root,pf]))
 w=call('write');print(n,v,w['end'],flush=True)
 c=call('check');inv=b.inventory(root)
 size=sum(x[0] for k,x in inv.items() if '/wal/' not in k)
 (h/(n+'.'+v+'.json')).write_text(json.dumps(dict(write=w,check=c,files=inv,size=size),indent=1))
 assert c['visible']==w['n']==w['end'][2] and c['parts']==c['partitions']
 if n in ('field','bdg'):
  with (h/(n+'.'+v+'-lines.log')).open('wb') as f:sp.run(['go','tool','pprof','-list=worker.*fast$',exe,pf],stdout=f,check=True)
  for opt in ('-cum',):
   with (h/(n+'.'+v+opt+'.log')).open('wb') as f:sp.run(['go','tool','pprof','-top',opt,'-nodecount=85',exe,pf],stdout=f,check=True)
with tempfile.TemporaryDirectory() as tmp:
 t=Path(tmp)
 for v in ['early','control']:build(t,v)
 for arg in sys.argv[1:]:run(t,*arg.split('.'))
