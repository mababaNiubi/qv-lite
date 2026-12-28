from pathlib import Path
import sys,tempfile,json,subprocess as sp,os
h=Path(__file__).resolve().parent
base=h.parent/"cardinality_20261226"
sys.path.insert(0,str(base.parent/'three_way_20261226'))
from bench import b,q
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 src=(base.parent/'write_cost_20261226'/'probe.py').read_text()
 exec(src[src.index('def build'):src.index(' s=q.replace')].replace("b.build(t,'budget')","pass").replace('First.Add(int64(len(ts)));','Runs.Add(1);if len(ts)==1{Singles.Add(1)};if len(ts)<16{Tiny.Add(int64(len(ts)))};First.Add(int64(len(ts)));').replace('var First,','var Runs,Singles,Tiny,First,'))
 build(t,'v2')
 mp=t/'map.json';o=json.loads(mp.read_text());f=b.c.parent/'engine'/'table_merge.go'
 g=f.read_text(encoding='utf8').replace('package engine','package engine\nimport (clock2 "time";at2 "sync/atomic")',1).replace('selected = slices.Clone(selected)','started:=clock2.Now();defer func(){MergeTime.Add(clock2.Since(started).Nanoseconds())}();selected = slices.Clone(selected)')+'\nvar MergeTime at2.Int64\n'
 (t/f.name).write_text(g,encoding='utf8');o['Replace'][str(f)]=str(t/f.name);mp.write_text(json.dumps(o))

 def patch(f,a,b2):
  y=Path(o['Replace'].get(str(f),f));z=y.read_text(encoding='utf8');assert a in z
  y=t/f.name;y.write_text(z.replace(a,b2,1),encoding='utf8');o['Replace'][str(f)]=str(y)
 e=f.parent;v=e.parent/'qvp'/'rowgroup.go'
 patch(v,'import (','import ("sync/atomic";')
 patch(v,'func (g *Group) AppendTo(dst *[]byte) (off, n int) {','var Stats [2][10]atomic.Int64;var Stage int;func (g *Group) AppendTo(dst *[]byte) (off, n int) { a:=&Stats[Stage];a[0].Add(1);a[1].Add(int64(g.Runs()));a[2].Add(int64(len(g.runTab)));a[3].Add(int64(len(g.vecs)));a[4].Add(int64(len(g.vals)));')
 patch(e/'part_writer.go','hdr := qvp.FrameHeader(raw, comp, codec)','a:=&qvp.Stats[qvp.Stage];a[5].Add(1);a[6].Add(int64(len(raw)));a[7].Add(int64(len(comp)));hdr := qvp.FrameHeader(raw, comp, codec)')
 patch(f,'import (clock2','import ("github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp";"runtime/pprof";"os";clock2')
 patch(f,'started:=clock2.Now()', 'qvp.Stage=1;pf,_:=os.Create(os.Args[1]+".prof");pprof.StartCPUProfile(pf);defer func(){pprof.StopCPUProfile();pf.Close()}();started:=clock2.Now()')
 if os.getenv("PASS")=="_frame":
  key="useTicks := w.store.kind"
  patch(e/'part_merge_rows.go',key,(h/'copy.txt').read_text()+key)
 elif os.getenv("PASS"):patch(e/'part_merge_rows.go','mergeRawPassMinRows = 256','mergeRawPassMinRows = 1')
 mp.write_text(json.dumps(o))
 main=q[:q.index('func main')].replace('"io"','"strconv";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('"encoding/binary"','')+(h/'body.txt').read_text()
 main=main.replace('"strconv";','"strconv";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp";').replace('m["total"]=', 'var stat [2][10]int64;for i:=range stat{for j:=range stat[i]{stat[i][j]=qvp.Stats[i][j].Load()}};m["stat"]=stat;m["mix"]=engine.Mix.Load();m["total"]=')
 f=h/'temp.go' ;f.write_text(main)
 try:sp.run(['go','build','-overlay',t/'map.json','-o',t/'bench.exe',f],check=True)
 finally:f.unlink()
 for arg in sys.argv[1:]:
  name=arg+os.getenv("PASS","");root=t/arg
  def run(mode):return json.loads(sp.check_output([t/'bench.exe',str(root),arg,mode]))
  seed=run('seed');initial=b.inventory(root)
  w=run('load');inv=b.inventory(root);check=run('read')
  data=dict(seed=seed,initial=initial,write=w,files=inv,check=check)
  (h/(name+'.json')).write_text(json.dumps(data,indent=1))
  with (h/(name+'.log')).open('w') as out:sp.run(['go','tool','pprof','-top','-cum',t/'bench.exe',str(root)+'.prof'],stdout=out,check=True)
  print(arg,w['cpu'],w['feed'],w['runs'],w['parts'],check['window'],flush=True)
