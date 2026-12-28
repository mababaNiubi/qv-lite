from pathlib import Path
import json,sys,os,subprocess as sp,tempfile
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'hit_cost_20261226'/'trial'))
import audit as a, driver
b=a.b;os.environ.pop('DIRECT',None);os.environ.pop('CACHE',None)
q=(b.h/'main.go').read_text()
plan="""
 if mode=="plan"{
 var out [][5]int64
 for _,id:=range rand.New(rand.NewSource(398452)).Perm(len(tags)){
 line:=lines[id];if len(line)==0{continue}
 slices.SortStableFunc(line,func(x,y db.Sample)int{return int(x.Tms-y.Tms)})
 j:=rand.New(rand.NewSource(int64(len(out)+7683))).Intn(max(1,len(line)-119))
 for _,start:=range []int{j,min(j+40,max(0,len(line)-80))}{
 stop:=min(len(line),start+80)
 out=append(out,[5]int64{int64(id),line[start].Tms,line[stop-1].Tms,int64(stop-start),int64(len(line))})
 };if len(out)>=1024{break}
 };ck(json.NewEncoder(os.Stdout).Encode(out));return}
"""
read="""
 if mode=="window"||mode=="line"{
 var w [][5]int64
 ck(json.NewDecoder(os.Stdin).Decode(&w))
 start:=ticks();OPENDB
 m["open"]=float64(ticks()-start)/float64(freq)
 for z:=0;z<3;z++{
 if mode=="line"&&z==2{break}
 var lat []int64;var count int64;var ms,me runtime.MemStats
 runtime.ReadMemStats(&ms);RESET
 total:=ticks();base:=cpu()
 for i:=0;i<len(w);i+=2{
 x:=w[i+z/2];lo,hi,nv:=x[1],x[2],x[3]
 if mode=="line"{if i>=384{break};lo=0;hi=math.MaxInt64;nv=x[4]}
 t0:=ticks();u,e:=GETDATA;ns:=(ticks()-t0)*1000000000/freq;ck(e);assert(int64(len(u))==nv)
 lat=append(lat,ns);count+=nv
 }
 sec:=float64(ticks()-total)/float64(freq)
 runtime.ReadMemStats(&me);slices.Sort(lat)
 r:=map[string]any{"ops":len(lat),"count":count,"p50":lat[len(lat)/2],"p95":lat[len(lat)*95/100],"seconds":sec,"cpu":cpu()-base,"alloc":(me.TotalAlloc-ms.TotalAlloc)/uint64(len(lat))}
 COUNTS
 m[[]string{"first","again","slide"}[z]]=r
 }
 CLOSEDB;emit();return}
"""
def make(s,v):
 vm=v=='vm';m=v=='m'
 read1=read.replace('OPENDB','d:=storage.MustOpenStorage(dir,opts)' if vm else 'd,e:=db.Open(dir,opts);ck(e)').replace('CLOSEDB','d.MustClose()' if vm else 'ck(d.Close())').replace('GETDATA',('get(d,' if vm else 'd.QueryFloat("m",')+'tags[x[0]],lo,hi)').replace('RESET','engine.IoBytes.Store(0);engine.RunHit.Store(0);engine.Hits.Store(0);engine.Miss.Store(0)' if m else '').replace('COUNTS','r["read"]=engine.IoBytes.Load();r["run"]=engine.RunHit.Load();r["hits"]=engine.Hits.Load();r["miss"]=engine.Miss.Load()' if m else '')
 if m:s=s.replace('mode, path, dir :=','engine.Policy=15;if os.Getenv("POL")=="base"{engine.Policy=0};mode, path, dir :=')
 if v=='v2':
  s=s.replace('"io"','"io";"math/rand"').replace('f, e := os.Open(path)','if os.Getenv("CACHE")=="off"{opts.FrameCacheBytes= -1};f,e:=os.Open(path)').replace('d, e = db.Open(dir, opts)\n\tck(e)\n\tparts',plan+'d, e = db.Open(dir, opts)\n\tck(e)\n\tparts')
 i=s.index('if mode == "query"');j=s.index('lines := make',i) if not vm else s.index('names:=make',i)
 s=s[:i]+read1+s[j:]
 call='d.AddRows(pts[:x],64)' if vm else 'ck(d.WriteFloatBatch("m", pts[:x]))'
 assert call in s
 s=s.replace('var before','var batch []int64;var before',1).replace(call,'bt:=ticks();'+call+';batch=append(batch,(ticks()-bt)*1000000000/freq)')
 s=s.replace('emit();return}', 'm["batch"]=batch;emit();return}',1) if vm else s.replace('m["allocated"] =','m["batch"]=batch;m["allocated"] =')
 if vm and 'm["batch"]=batch;emit();return}' in s:
  s=s.replace('m["batch"]=batch;emit();return}', 'emit();return}').replace('m["allocated"]=','m["batch"]=batch;m["allocated"]=')
 return s
def build(t):
 def compileq(tmp,v,main):
  p=h/'temp.go';p.write_text(make(main,'m'))
  try:sp.run(['go','build','-overlay',tmp/'map.json','-o',tmp/'m.exe',p],check=True)
  finally:p.unlink()
 a.compileq=compileq;a.build(t)
 for v,s in [('v2',q),('vm',driver.src)]:
  p=h/'temp.go';p.write_text(make(s,v))
  try:sp.run(['go','build','-o',t/(v+'.exe'),p],cwd=h if v=='vm' else None,check=True)
  finally:p.unlink()
def run(t,n,v):
 root=t/(v+n);exe=t/(v+'.exe');path=a.path(n)
 def call(mode,off=False,base=False):
  p=sp.run([exe,mode,path,root],input=(h/(n+'.plan')).read_bytes() if mode in ['window','line'] else b'',capture_output=True,env=dict(os.environ,CACHE='off' if off else '',POL='base' if base else ''))
  if p.returncode:print(p.stderr.decode(errors='replace')[-1100:]);p.check_returncode()
  return json.loads(p.stdout)
 dst=h/(n+'.'+v+'.json')
 data=dict(write=call('write'),closed=b.inventory(root))
 def save():dst.write_text(json.dumps(data))
 save()
 for key,off,base in [('normal',False,False)]+([('off',True,False)] if v!='vm' else [])+([('orig',False,True),('origOff',True,True)] if v=='m' else []):
  data[key]={k:call(k,off,base) for k in ['window','line']};save()
 data['check']=call('check');data['files']=b.inventory(root);save()
 print(n,v,data['write']['seconds'],data['check'],flush=True)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
  t=Path(td);build(t)
  for i,n in enumerate(sys.argv[1:]):
   (h/(n+'.plan')).write_bytes(sp.check_output([t/'v2.exe','plan',a.path(n),t/'none']))
   for v in (['m','v2','vm'] if i%2==0 else ['vm','v2','m']):run(t,n,v)
