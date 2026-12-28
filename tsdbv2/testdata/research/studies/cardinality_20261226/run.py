from pathlib import Path
import sys,tempfile,json,subprocess as sp,os
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import b,q
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 src=(h.parent/'write_cost_20261226'/'probe.py').read_text()
 exec(src[src.index('def build'):src.index(' s=q.replace')].replace("b.build(t,'budget')","pass").replace('First.Add(int64(len(ts)));','Runs.Add(1);if len(ts)==1{Singles.Add(1)};if len(ts)<16{Tiny.Add(int64(len(ts)))};First.Add(int64(len(ts)));').replace('var First,','var Runs,Singles,Tiny,First,'))
 build(t,'v2')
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
