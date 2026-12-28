from pathlib import Path
import sys,tempfile,json,subprocess as sp,os
h=Path(__file__).resolve().parent
base=h.parent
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
 main=q[:q.index('func main')].replace('"io"','"strconv";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('"encoding/binary"','')+(h/'body.txt').read_text()
 f=h/'temp.go';f.write_text(main)
 try:sp.run(['go','build','-overlay',t/'map.json','-o',t/'bench.exe',f],check=True)
 finally:f.unlink()
 for arg in sys.argv[1:]:
  root=t/arg
  def run(mode):return json.loads(sp.check_output([t/'bench.exe',str(root),arg,mode]))
  seed=run('seed');initial=b.inventory(root)
  w=run('load');inv=b.inventory(root);check=run('read')
  data=dict(seed=seed,initial=initial,write=w,files=inv,check=check)
  (h/(arg+'.json')).write_text(json.dumps(data,indent=1))
  print(arg,w['cpu'],w['feed'],w['runs'],w['parts'],check['window'],flush=True)
