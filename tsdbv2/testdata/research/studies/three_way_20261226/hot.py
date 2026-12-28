import bench as b
from bench import h,sp,tempfile,Path,a,json
b.read=b.read.replace('for z:=0;z<3;z++{','w=w[:8];for z:=0;z<2;z++{if z==1{one:=w;for range 63{w=append(w,one...)}}').replace('if i>=384{break};','')
with tempfile.TemporaryDirectory() as td:
 t=Path(td);b.build(t)
 for n,vs in [('field',['m','v2','vm']),('bdg',['vm','v2','m'])]:
  for v in vs:
   db=t/(n+v)
   def call(k):
    return json.loads(sp.check_output([t/(v+'.exe'),k,a.path(n),db],input=(h/(n+'.plan')).read_bytes(),stderr=sp.DEVNULL))
   rec={k:call(k) for k in ('write','window','line','check')}
   rec['files']=b.b.inventory(db)
   (h/(n+'.'+v+'.hot.json')).write_text(json.dumps(rec))
   print(n,v,rec['write']['seconds'],rec['window']['again'],rec['line']['again'],flush=True)
