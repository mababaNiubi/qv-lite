"""Windows. Reuse the disposable server, WAL timers and crash verifier in soak/."""
from pathlib import Path
import json, sys, tempfile, subprocess, os
root = Path(__file__).resolve().parent
soak = Path("internal/server/testdata/soak")
sys.path.insert(0,str(soak.resolve()))
def change(s, *edits):
    for before, after in edits:
        assert s.count(before)==1,before
        s=s.replace(before,after)
    return s
def read(p):
    return Path(p).read_text(encoding="utf8")
def build_driver(build,path):
    with tempfile.TemporaryDirectory(dir="_audit") as tmp:
        folder=Path(tmp).resolve()
        files={}
        def put(src, text):
            dst=folder/Path(src).name
            dst.write_text(text,encoding="utf8")
            files[str(Path(src).resolve())]=str(dst)
        f=soak/"main.go"
        s=read(f)
        i=s.index('c := open()',s.index('for k := range n {'))
        j=s.index('}()',i)
        s=s[:i]+"""produce(k,start,end,&offsets[k],&stopped,func(e error){
            if errors.Is(e,client.ErrUnknown){unknown.Add(1)}
            if busy(e){busyW.Add(1)}
            fail(e)
        })
        """+s[j:]
        if paced:
            s=change(s,("for k := range n {","for range 1 {"),("produce(k,start,end,&offsets[k]","paced(start,end,offsets"))
        put(f,change(s,('sent := time.Now()',"""qt:=&client.Probe{ID:strconv.Itoa(i)}
            ctx:=context.WithValue(ctx,client.ProbeKey{},qt)
            sent := time.Now()"""),('rpc := done.Sub(sent)',"""rpc := done.Sub(sent)
            emit(map[string]any{"q":i,"latestRead":(i/n)%2==0,"rpc":rpc.Nanoseconds(),"total":d.Nanoseconds(),"wrote":qt.Wrote.Load()-sent.UnixNano(),"first":qt.First.Load()-sent.UnixNano()})"""))+read(root/("paced.go" if paced else "driver.go")).split("// DRIVER")[1])
        f="client/writer.go"
        put(f,change(read(f),("type WriterOptions struct {","type WriterOptions struct {\nProbe func(int,time.Duration,bool)"),
            ("type receipt struct {","type receipt struct {\n elapsed time.Duration; early bool"),
            ("w.confirmed.Add(uint64(head.n))","w.confirmed.Add(uint64(head.n));w.opt.Probe(head.n,head.elapsed,head.early)"),
            ("p.err = w.c.writeBatch(context.WithValue(w.c.root, admissionKey{}, a), b, p.n)","t:=time.Now(); p.err = w.c.writeBatch(context.WithValue(w.c.root, admissionKey{}, a), b, p.n);p.elapsed=time.Since(t);p.early=a.seen.Load()")))
        f="client/client.go"
        put(f,change(read(f),('import (','import (\n"net/http/httptrace"\n"sync/atomic"'),
           ("req.GetBody = nil", """req.GetBody = nil
           if q,ok:=ctx.Value(ProbeKey{}).(*Probe);ok{
               req.Header.Set("X-Probe-ID",q.ID)
               req=req.WithContext(httptrace.WithClientTrace(req.Context(),&httptrace.ClientTrace{
                 WroteRequest:func(httptrace.WroteRequestInfo){q.Wrote.Store(time.Now().UnixNano())},
                 GotFirstResponseByte:func(){q.First.Store(time.Now().UnixNano())},
               }))
           }"""))+"""
type ProbeKey struct{}
type Probe struct{ ID string; Wrote,First atomic.Int64 }
""")
        overlay=folder/"driver.json"
        overlay.write_text(json.dumps({"Replace":files}))
        subprocess.run(build+["-overlay",overlay,path],check=True)

def server(patch):
    patch("internal/server/monitor.go",[
        ("type requestTrace struct {","type requestTrace struct {\n id string; before,call int64"),
        ("t.release()", """if t.id!="" && t.status==200{
            end:=time.Since(t.start).Nanoseconds()
            timings.Store(t.id,[3]int64{t.before,t.call,end})
        }
        if t.kind==classWrite && t.status==200 {handleNS.Add(uint64(time.Since(t.start)))}
        t.release()""")],extra="""
    var timings sync.Map
    var handleNS atomic.Uint64
    func probeStatus() any{
        m:=map[string]any{}
        timings.Range(func(k,v any)bool{m[k.(string)]=v;timings.Delete(k);return true})
        return map[string]any{"queries":m,"handler":handleNS.Load(),"threads":runtime.NumGoroutine()}
    }
    """)
    patch("internal/server/http.go",[("defer trace.finish()",'''trace.id=r.Header.Get("X-Probe-ID"); defer trace.finish()''')])
    patch("internal/server/data.go",[("item, e := h.latest(p.tag)","t0:=time.Now();o.trace.before=t0.Sub(o.trace.start).Nanoseconds();item, e := h.latest(p.tag);o.trace.call=time.Since(t0).Nanoseconds()")])
    patch("internal/server/transport.go",[("scanErr = h.db.VisitRange","t0:=time.Now();o.trace.before=t0.Sub(o.trace.start).Nanoseconds(); scanErr = h.db.VisitRange"),
        ("if scanErr == nil {","o.trace.call=time.Since(t0).Nanoseconds();if scanErr == nil {")])

def main():
    global paced
    paced="--paced" in sys.argv
    sys.argv=[sys.argv[0],"12","125","50","--profile"]
    sync=change(read(soak/"sync_probe.py"),('        prefix = ', '        server(patch)\n        prefix = '),
        ('"stages":wal.ProbeSample(),','"probe":probeStatus(),"stages":wal.ProbeSample(),'))
    # Share the same build-only edit helper, with no production source changes.
    ns=dict(server=server)
    exec(compile(sync,"sync_probe.py","exec"),ns)
    runner=change(read(soak/"run.py"),
        ('from sync_probe import build_probe','build_probe=observer'),
        ('elif exe == "qv-server" and "--profile"','elif exe=="driver":\n        build_driver(build,path)\n    elif exe == "qv-server" and "--profile"'),
        ('base = pl.Path("_audit/soak")','base = pl.Path("_audit/stage3")'),
        ('at = t, **m,','at=t, stamp=time.monotonic()-start, client=sample(proc), **m,'))
    if paced:
        runner=change(runner,("writers, seconds, rate =", """import ctypes as ct
def system_seconds():
    i,k,u=[ct.c_ulonglong() for _ in range(3)]
    assert ct.windll.kernel32.GetSystemTimes(ct.byref(i),ct.byref(k),ct.byref(u))
    return (k.value+u.value-i.value)/1e7
writers, seconds, rate ="""),("client=sample(proc),","client=sample(proc), syscpu=system_seconds(),"))
    exec(compile(runner,"run.py","exec"),dict(observer=ns["build_probe"],build_driver=build_driver))
if __name__=="__main__":
    main()
