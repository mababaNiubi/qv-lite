import sys,os,json,tempfile,subprocess as sp
from pathlib import Path
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import b,q,a
src=(h.parent/'write_cost_20261226'/'probe.py').read_text()
exec(src[src.index('def build'):src.index(' s=q.replace')].replace("b.build(t,'budget')","pass").replace('First.Add(int64(len(ts)));','Runs.Add(1);First.Add(int64(len(ts)));').replace('var First,','var Runs,Singles,Tiny,First,'))
with tempfile.TemporaryDirectory() as tmp:
 t=Path(tmp);build(t,'v2')
 p=t/'part_merge_rows.go'
 p.write_text(p.read_text(encoding='utf8').replace('import (','import ("encoding/json";"os";',1).replace('perCursor := min','coverage(active,cutoff);perCursor := min')+(h/'hook.txt').read_text(),encoding='utf8')

 src=p.read_text(encoding='utf8').replace('coverage(active,cutoff);','').replace('if strictNonOverlap {','ok:=coverage(active,cutoff);if strictNonOverlap || ok {').replace('func coverage(ps []*part,cut int64){','func coverage(ps []*part,cut int64)bool{good:=true;last:=map[uint32]int64{};').replace('id[3]=len(owners)','if t,has:=last[s];has&&t>=ts[0]{good=false};last[s]=ts[len(ts)-1];id[3]=len(owners)').replace('stats,repeat,small,dups,intlv','stats,repeat,small,dups,intlv,good')
 p.write_text(src.rstrip()[:-1]+'return good}',encoding='utf8')
 for mode in sys.argv[1:]:
  main=q.replace('"io"','"io";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('m["allocated"] =','m["pass"]=engine.Pass.Load();m["again"]=engine.Again.Load();m["allocated"] =')
  if mode=='default':main=main.replace('31 * 24 * time.Hour, MaxParts: 1, MemtableBytes: 128 << 20, FlushInterval: -1, Sync: db.Synced','time.Hour')
  if mode=='cycle':main=q[:q.index('func main')].replace('"io"','"strconv";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"').replace('"encoding/binary"','')+(h.parent/'cardinality_20261226'/'body.txt').read_text()
  f=h/'alt.go';f.write_text(main)
  try:sp.run(['go','build','-overlay',t/'map.json','-o',t/'bench.exe',f],check=True)
  finally:f.unlink()
  for n in (['s1000000','c1000000'] if mode=='cycle' else ['field','bdg']):
   k=mode+n;root=t/k;trace=h/(k+'.jsonl');trace.write_text('');os.environ['TRACE']=str(trace)
   def call(arg):return json.loads(sp.check_output([t/'bench.exe',*([root,n,arg] if mode=='cycle' else [arg,a.path(n),root])]))
   if mode=='cycle':call('seed');w=call('load');c=call('read')
   else:w=call('write');c=call('check');assert w['n']==c['visible']
   (h/(k+'.json')).write_text(json.dumps([w,c,b.inventory(root)]));print(k,c['parts'],len(trace.read_text().splitlines()),flush=True)
