"""Run from repo root. Only temporary go build overlays, no change to storage or installed Go."""
from pathlib import Path
import tempfile,json,os,sys,subprocess as sp
here=Path(__file__).resolve().parent
src=here.parent/"server_retry_reliability_20270101"
def patch(s,a,b):
    assert s.count(a)==1,a
    return s.replace(a,b)
isolated=True
def run(work):
    repl={}
    def overlay(path,s):
        dest=work/(Path(path).parent.name+"_"+Path(path).name)
        dest.write_text(s,encoding="utf8")
        repl[str(Path(path).resolve())]=str(dest)
    path=Path(sp.check_output(["go","env","GOROOT"],text=True).strip())/"src/os/file_posix.go"
    s=patch(path.read_text(),'"internal/testlog"','"internal/testlog";"sync/atomic"')
    overlay(path,patch(s,'func (f *File) Sync() error {','''var Cost [21]atomic.Int64;var SyncBusy atomic.Int64;var ProbeCalls,ProbeTime atomic.Int64
func (f *File) Sync() error {
 if f!=nil && len(f.Name())>=4 && f.Name()[len(f.Name())-4:]==".wal" {
    SyncBusy.Add(1);defer SyncBusy.Add(-1);start:=time.Now()
    defer func(){ProbeTime.Add(time.Since(start).Nanoseconds());ProbeCalls.Add(1)}()
 }
'''))
    path=Path("internal/server/admin.go")
    s=patch(path.read_text(encoding="utf8"),'"crypto/rand"','"crypto/rand";"os"')
    overlay(path,patch(s,'"sync_round_ns":','"file_calls":os.ProbeCalls.Load(),"file_ns":os.ProbeTime.Load(),"sync_round_ns":'))
    path=Path("internal/server/stream.go")
    s=path.read_text(encoding="utf8")
    s=patch(s,"var slotIdx int","beforeAdmission:=time.Now();var slotIdx int")
    s=patch(s,"err := s.appendView(h, b)","probeAdmission.Add(time.Since(beforeAdmission).Nanoseconds());err := s.appendView(h, b)")
    overlay(path,s)
    path=Path("internal/server/admin.go")
    s=Path(repl[str(path.resolve())]).read_text(encoding="utf8")
    overlay(path,patch(s,'"file_calls":','"actual_slots":cap(s.dataSlots),"costs":func()[]int64{a:=make([]int64,len(os.Cost));for i:=range a{a[i]=os.Cost[i].Load()};return a}(),"admission_ns":probeAdmission.Load(),"slot_ns":s.obs.streamSlotWaitNS.Load(),"file_calls":').replace('"crypto/rand";','"crypto/rand";"sync/atomic";')+"\nvar probeAdmission atomic.Int64\n")
    path=Path("client/lane.go")
    s=path.read_text(encoding="utf8")
    old=sp.check_output(["git","show","3eaa5f8:client/lane.go"]).decode()
    sig="func (l *tableLane) trySend("
    def variant(s,name):
        body=s[s.index(sig):s.index("func (l *tableLane) sendHTTPAttempt")]
        return body.replace("trySend(",name+"(")
    s=s[:s.index(sig)]+variant(s,"newSend")+variant(old,"oldSend")+s[s.index("func (l *tableLane) sendHTTPAttempt"):]
    s=patch(s,'import (','import (\n"os"')
    s=patch(s,'type tableLane struct {','type tableLane struct {\n group int')
    s=patch(s,'pb := &laneBatch{lane: l, holder:', '''tag:=l.stageRows[0].Tag
    if len(tag)>=7 && tag[:5]=="live-" {
       l.group=int(tag[6]&1)^flip; if tag[5]=='l'{l.group=flip}
    }
    pb := &laneBatch{lane: l, holder:''')
    if isolated: s=patch(s,"l.group=int(tag[6]&1)^flip; if tag[5]=='l'{l.group=flip}","l.group=flip")
    s=patch(s,"before := true","probe[l.group].checks.Add(1); before := true")
    s+="""
var flip=func()int{if os.Getenv("PAIR")=="reverse"{return 1};return 0}()
var probe [2]struct{calls,checks,post,elapsed,ack,done,queue,pipe,retries atomic.Int64}
func (l *tableLane) trySend(pb *laneBatch) bool {
 p:=&probe[l.group]
 p.calls.Add(1)
 if !pb.retryStart.IsZero(){p.retries.Add(1)}
 pb.costGroup=l.group
 pb.begin=time.Now()
 var ok bool
 if l.group==0 {ok=l.oldSend(pb)} else {ok=l.newSend(pb)}
 p.elapsed.Add(time.Since(pb.begin).Nanoseconds())
 if l.usePOST{p.post.Add(1)}
 return ok
}
func Cost() [2]map[string]int64{
 var out [2]map[string]int64
 for i:=range probe{
 p:=&probe[i]
 out[i]=map[string]int64{"calls":p.calls.Load(),"checks":p.checks.Load(),"post":p.post.Load(),"submit":p.elapsed.Load(),"pipe":p.pipe.Load(),"queue":p.queue.Load(),"ack":p.ack.Load(),"done":p.done.Load(),"retries":p.retries.Load()}
 }
 return out
}
"""
    overlay(path,s)
    path=Path("client/stream.go")
    s=patch(path.read_text(encoding="utf8"),'type laneBatch struct {','type laneBatch struct {\n begin time.Time;costGroup int')
    s=patch(s,'s.seq++','probe[pb.costGroup].queue.Add(time.Since(pb.begin).Nanoseconds()); s.seq++')
    s=s.replace('pb.err = err\n\tpb.state.Store(st)','if st==stDurable {probe[pb.costGroup].ack.Add(time.Since(pb.begin).Nanoseconds());probe[pb.costGroup].done.Add(1)};pb.err = err\n\tpb.state.Store(st)')
    s=patch(s,'_, err := s.pw.Write(frameHdr)','pipeStart:=time.Now();_, err := s.pw.Write(frameHdr)')
    s=patch(s,'_, err = s.pw.Write(pb.buf)','_, err = s.pw.Write(pb.buf);probe[pb.costGroup].pipe.Add(time.Since(pipeStart).Nanoseconds())')
    overlay(path,s)
    def read(name,imports='"os";"time"'):
        path=Path(name)
        return path,path.read_text(encoding="utf8").replace('import (','import (\n '+imports,1)
    path,s=read("internal/server/data.go",'"os"')
    i=s.index("func (s *Server) appendView")
    overlay(path,s[:i]+patch(s[i:],"err := h.db.WriteFloatBatch","os.Cost[0].Add(time.Since(start).Nanoseconds());err := h.db.WriteFloatBatch"))
    path,s=read("tsdb/engine/table_ingest.go")
    s=s.replace("in.mu.Lock()","lockStart:=time.Now();in.mu.Lock();os.Cost[1].Add(time.Since(lockStart).Nanoseconds())",1)
    s=patch(s,"tbl.progress.queue.wait(in.cond)","tq:=time.Now();tbl.progress.queue.wait(in.cond);os.Cost[2].Add(time.Since(tq).Nanoseconds());os.Cost[3].Add(1)")
    s=patch(s,"s := tbl.resolveSeries(pts[i].Tag)","s := tbl.resolveSeries(pts[i].Tag)")
    s=s.replace("for i := range pts {","tc:=time.Now();for i := range pts {",1)
    s=patch(s,"tbl.acceptBatch(blk, len(pts), 0)","os.Cost[4].Add(time.Since(tc).Nanoseconds());tbl.acceptBatch(blk, len(pts), 0)")
    overlay(path,s)
    path,s=read("tsdb/engine/table_write.go")
    s=patch(s,"if err := tbl.waitWALBudget();","tb:=time.Now();if err := tbl.waitWALBudget();")
    s=patch(s,"limit := tbl.writeCutoff()","os.Cost[5].Add(time.Since(tb).Nanoseconds());limit := tbl.writeCutoff()")
    s=patch(s,"func (tbl *Table) ingestBlock(blk *ingestBlock) error {","""func (tbl *Table) ingestBlock(blk *ingestBlock) error {
    startBlock:=time.Now();defer func(){os.Cost[6].Add(time.Since(startBlock).Nanoseconds());os.Cost[7].Add(1)}()""")
    s=patch(s,"m.BeginBlock()","buildStart:=time.Now();m.BeginBlock()")
    s=patch(s,"err := tbl.appendWALAndPublish(m)","os.Cost[8].Add(time.Since(buildStart).Nanoseconds());publishStart:=time.Now();err := tbl.appendWALAndPublish(m);os.Cost[9].Add(time.Since(publishStart).Nanoseconds())")
    overlay(path,s)
    path,s=read("tsdb/wal/shared_wal.go")
    s=s.replace("j.mu.Lock()","tw:=time.Now();j.mu.Lock();os.Cost[10].Add(time.Since(tw).Nanoseconds())",1)
    overlay(path,s)
    path,s=read("tsdb/wal/wal.go",'"time"')
    s=patch(s,"n, err := w.f.Write(frames)", """idx:=11
    if os.SyncBusy.Load()>0 {idx=16}
    t0:=time.Now()
    n, err := w.f.Write(frames)
    dt:=time.Since(t0).Nanoseconds()
    os.Cost[idx].Add(1);os.Cost[idx+1].Add(dt);os.Cost[idx+2].Add(int64(n))
    if dt>1000000 {os.Cost[idx+3].Add(1);os.Cost[idx+4].Add(dt)}""")
    overlay(path,s)
    path,s=read("internal/server/security.go",'"os"' if '"os"' not in Path("internal/server/security.go").read_text(encoding='utf8') else '')
    s=patch(s,"make(chan struct{}, writeProcessors)","make(chan struct{}, probeSlots())")
    overlay(path,s+'\nfunc probeSlots() int {if os.Getenv("QV_COST_SLOTS")=="4"{return 4};return writeProcessors}\n')
    ov=work/"overlay.json"
    ov.write_text(json.dumps({"Replace":repl}))
    drv=(src/"driver.go").read_text(encoding="utf8")
    drv=patch(drv,'"type": "final", "clean_close": false,\n\t\t"supply_s":','"cost":client.Cost(),"per":confirmed,"type": "final", "clean_close": false,\n\t\t"supply_s":')
    (work/"driver.go").write_text(drv,encoding="utf8")
    ab=(src/"ab.py").read_text(encoding="utf8").replace('"build", "-o"','"build","-overlay",str(here/"overlay.json"),"-o"')
    ab=patch(ab,'all_summaries.append(summary)','all_summaries.append(summary); print(summary["cost"],summary["samples"][-1],summary["per"],flush=True)')
    ab=patch(ab,'seq = [("current", c_bins)]','seq = [(label,c_bins) for label in ["four","eight","four"]]')
    ab=patch(ab,'denv = dict(env,','denv = dict(env, PAIR="reverse",')
    ab=patch(ab,'env = dict(os.environ, QV_PROFILE=', 'env = dict(os.environ,QV_COST_SLOTS="4" if label=="four" else "8", QV_PROFILE=')
    ab=patch(ab,'stdout=ef, stderr=ef','stdout=ef, stderr=ef, env=env')
    i=ab.index('                kill_at =')
    j=ab.index('                s.kill()',i)
    ab=ab[:i]+'''                for k in range(1,duration+1):
                    time.sleep(max(0,t0+k-time.monotonic()))
                    stats=admin_http("GET","status")
                    assert stats['actual_slots']==int(env['QV_COST_SLOTS'])
                    metrics_samples.append({name:stats[name] for name in ("actual_slots","costs","admission_ns","slot_ns","file_calls","file_ns","sync_round_ns","sync_wait_ns","sync_publish_ns","write_append_ns","sync_rounds","sync_requests")})
                    metrics_samples[-1].update(handles=proc_mem(s)["handles"],rss=proc_mem(s)["rss"],s_cpu=server_cpu(s),goroutines=None,stream_active=None)
'''+ab[j:]
    ab=patch(ab,'summary = {','summary = {"samples":samples,"per":final["per"],"cost":final["cost"],')
    ab=patch(ab,'MODE_DUR[m], 0 if','20, 0 if')
    (work/"ab.py").write_text(ab,encoding="utf8")
    sp.run([sys.executable,"-X","utf8",str(work/"ab.py"),".","writer"],env=dict(os.environ,QV_PAIR_ONLY="current"),check=True)
    (here/"checked.json").write_bytes((work/"ab_summary.json").read_bytes())
with tempfile.TemporaryDirectory() as d:
    run(Path(d))
