# Additional bounded concurrent fixed arrivals. Keep measurements local to each reader.
exec(__import__("pathlib").Path(__file__).with_name("build.py").read_text(encoding="utf8"))
s=p.read_text(encoding="utf8")
i=s.index("var service,")
j=s.index("}()",i)
s=s[:i]+"""type item struct{service,wait,delay,read,rows int64}
var buf [1200]item
var wg sync.WaitGroup
for w:=0;w<4;w++{wg.Add(1);go func(){defer wg.Done()
for k:=w;k<len(buf);k+=4{
due:=start.Add(time.Duration(k)*500*time.Microsecond)
time.Sleep(time.Until(due))
tag:=pts[k*733%1000].Tag
if mixed{tag=pts[2*(k*733%1000)+1].Tag}
delay:=time.Since(due).Microseconds();now:=monotonicNanos()
db.filesMu.RLock()
if err:=db.errClosed();err!=nil{t.Error(err);return}
if err:=db.waitPublication();err!=nil{t.Error(err);return}
ready:=monotonicNanos()
series:=db.series.resolve(tag)
if series==nil{t.Error("missing");return}
snap:=db.acquire()
got,e:=db.query(snap,series.ID,0,math.MaxInt64)
db.release(snap)
db.filesMu.RUnlock()
if e!=nil{t.Error(e);return}
end:=monotonicNanos()
buf[k]=item{(end-now)/1000,(ready-now)/1000,delay,(end-ready)/1000,int64(len(got))}
}}()}
wg.Wait()
var data [6][]int64
for _,x:=range buf{
for i,v:=range []int64{x.service,x.wait,x.delay,x.service+x.delay}{data[i]=append(data[i],v)}
i:=4;if x.rows>2000{i=5}
data[i]=append(data[i],x.read)
log=append(log,sample{x.service*1000,x.wait*1000})
}
for i,x:=range data{slices.Sort(x);if len(x)>0{fmt.Println("FIX",i,len(x),x[len(x)/2],x[len(x)*99/100],x[len(x)-1])}}
"""+s[j:]
p=a/"concurrent.go"
p.write_text(s.replace('"runtime"','"runtime";"sync"'),encoding="utf8")
files[str(v/"engine/joint_test.go")]=str(p)
# Use the same executable for both schedules. The switch is set once before starting the table.
src=v/"engine/table_ingest.go"
s=src.read_text(encoding="utf8").replace('import (','import ("os"\n').replace('published := in.done','published := in.done').replace('in.publication.advance(published)','if !legacy {in.publication.advance(published)}').replace('in.notifyPublicationLocked()\n\t\t}\n\t\tfor _, blk := range blocks {','}\n if failed!=nil||legacy&&len(blocks)>0{in.notifyPublicationLocked()}\n for _, blk := range blocks {')
assert 'legacy&&' in s
p=a/"schedule.go"
p.write_text(s+'\nvar legacy=os.Getenv("OLD_SCHEDULE")!=""\n',encoding="utf8")
files[str(src)]=str(p)
(a/"concurrent.json").write_text(json.dumps({"Replace":files}))

