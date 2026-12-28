from pathlib import Path
import sys,os,subprocess,tempfile,json
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'layout_cost_20261225'))
import run as b
os.environ.update(GOTOOLCHAIN='go1.27.4',CGO_ENABLED='0',GOMAXPROCS='4')
a=(b.h/'main.go').read_text()
src=(h/'vm.go.txt').read_text()+a[a.index('func peak'):a.index('opts :=')]+'''
os.Args=os.Args[:1];flag.Parse()
opts:=storage.OpenOptions{Retention:100*365*24*time.Hour,FutureRetention:100*365*24*time.Hour}
'''+a[a.index('f, e := os.Open'):a.index('parts, e := d.PartCount')]+a[a.index('type win struct'):a.index('lines := make')]+'''
 names:=make([][]byte,len(tags));for i,t:=range tags{names[i]=storage.MarshalMetricNameRaw(nil,[]prompb.Label{{Name:"__name__",Value:"m"},{Name:"tag",Value:t}})}
 lines:=make([][]sample,len(tags));pts:=make([]storage.MetricRow,4096)
 var d *storage.Storage
 var before,after runtime.MemStats
 runtime.ReadMemStats(&before);baseCPU:=cpu();start:=ticks()
 if mode=="write"{d=storage.MustOpenStorage(dir,opts)}
 badTime:=0
 for i:=0;i<n;i+=4096{x:=min(n-i,4096);read(buf[:20*x])
 for j:=0;j<x;j++{p:=buf[j*20:];t:=int64(le.Uint64(p));id:=le.Uint32(p[8:]);v:=math.Float64frombits(le.Uint64(p[12:]))
 if t%1000000!=0{badTime++}
 if d!=nil{pts[j]=storage.MetricRow{MetricNameRaw:names[id],Timestamp:t/1000000,Value:v}}else{lines[id]=append(lines[id],sample{t,v})}
 }
 if d!=nil{d.AddRows(pts[:x],64)}
 }
 m["subms"]=badTime
 if d!=nil{
 m["feed"]=float64(ticks()-start)/float64(freq);d.DebugFlush()
 m["flush"]=float64(ticks()-start)/float64(freq)
 ck(d.ForceMergePartitions(""));d.MustClose()
 m["seconds"]=float64(ticks()-start)/float64(freq);m["cpu"]=cpu()-baseCPU
 runtime.ReadMemStats(&after);m["allocated"]=after.TotalAlloc-before.TotalAlloc;emit();return}
 d=storage.MustOpenStorage(dir,opts)
 total,tm,bad:=0,0,0;maxErr:=0.
 for i,line:=range lines{
 got,e:=get(d,tags[i],0,math.MaxInt64);ck(e)
 slices.SortStableFunc(line,func(x,y sample)int{return int(x.Tms-y.Tms)})
 total+=len(got);tm+=max(len(got),len(line))-min(len(got),len(line))
 for j,x:=range got[:min(len(got),len(line))]{
 if x.Tms!=line[j].Tms{tm++;continue}
 if math.Float64bits(x.V)!=math.Float64bits(line[j].V){bad++;maxErr=max(maxErr,math.Abs(x.V-line[j].V))}
 }}
 m["visible"]=total;m["timeErr"]=tm;m["bitErr"]=bad;m["maxAbs"]=maxErr;d.MustClose();emit()
}
'''
src=src.replace('d, e := db.Open(dir, opts)','d:=storage.MustOpenStorage(dir,opts)').replace('ck(d.Close())','d.MustClose()').replace('d.QueryFloat("m",','get(d,')
def build(t):
 p=h/'vm_main.go';p.write_text(src)
 try:subprocess.run(['go','build','-mod=mod','-o',t/'vm.exe',p],cwd=h,check=True)
 finally:p.unlink()
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:build(Path(td))
