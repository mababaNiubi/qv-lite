"""Build-only attribution for run.py --tail. No change to the embedded engine.

In one disposable process alternate the normal request counters and idle pins
(A) with those two costs elided (B), ABBA every four status intervals. No
tenant limits, no idle closes. Join successful timed reads by driver sequence.
"""
import json
import pathlib
import subprocess
import sys
import tempfile


def build_tail(build, path):
    with tempfile.TemporaryDirectory(dir="_audit") as tmp:
        root = pathlib.Path(tmp).resolve()
        files = {}

        def patch(name, edits, extra=""):
            src = pathlib.Path(name).resolve()
            code = src.read_text(encoding="utf8")
            for before, after in edits:
                assert code.count(before) == 1, (name, before)
                code = code.replace(before, after)
            dst = root / src.name
            dst.write_text(code + extra, encoding="utf8")
            files[str(src)] = str(dst)

        patch("internal/server/monitor.go", [
            ("type requestTrace struct {", """type requestTrace struct {
                probeID string
                probePhase uint64
                probeStart time.Time
                probeElapsed int64
                omit bool"""),
            ("t.release()", """if t.probeID!="" && t.status==200 {
                    elapsed:=time.Since(t.start).Nanoseconds()
                    probeMu.Lock()
                    probeRows[t.probeID]=[4]int64{int64(t.probePhase), t.probeStart.Sub(t.start).Nanoseconds(),t.probeElapsed,elapsed}
                    probeMu.Unlock()
                }
                if t.omit { return }
                t.release()""")
        ], """
        var probeMu sync.Mutex
        var probePhase atomic.Uint64
        var probeRows=map[string][4]int64{}
        func takeProbe() map[string][4]int64{
            probeMu.Lock()
            defer probeMu.Unlock()
            rows:=probeRows
            probeRows=map[string][4]int64{}
            probePhase.Add(1)
            return rows
        }
        """)
        patch("internal/server/http.go", [
            ("s.obs.calls[trace.kind].active.Add(1)", """
             trace.probePhase=probePhase.Load()
             if trace.kind==classLatest || trace.kind==classScan {trace.probeID=r.Header.Get("X-Probe-ID")}
             phase:=trace.probePhase%4
             trace.omit=(phase==1||phase==2) && trace.kind!=classControl
             if !trace.omit {s.obs.calls[trace.kind].active.Add(1)}""")
        ])
        patch("internal/server/governor.go", [
            ("if !g.pin(db) {", "if t.omit {return true}; if !g.pin(db) {")
        ])
        patch("internal/server/data.go", [
            ("item, e := h.latest(p.tag)", """o.trace.probeStart=time.Now()
            item, e := h.latest(p.tag)
            o.trace.probeElapsed=time.Since(o.trace.probeStart).Nanoseconds()""")
        ])
        patch("internal/server/transport.go", [
            ("scanErr = h.db.VisitRange", "o.trace.probeStart=time.Now(); scanErr = h.db.VisitRange"),
            ("if scanErr == nil {","o.trace.probeElapsed=time.Since(o.trace.probeStart).Nanoseconds();if scanErr == nil {")
        ])
        patch("internal/server/admin.go", [('"sync_requests":','"probe":takeProbe(),"sync_requests":')])
        patch("client/client.go", [('req.GetBody = nil',"""req.GetBody=nil
            if id,ok:=ctx.Value(ProbeID{}).(string);ok{req.Header.Set("X-Probe-ID",id)}""")],
            "type ProbeID struct{}\n")
        patch("internal/server/testdata/soak/main.go", [
            ("sent := time.Now()", "ctx:=context.WithValue(ctx,client.ProbeID{},strconv.Itoa(i));sent := time.Now()"),
            ("rpc := done.Sub(sent)", """rpc := done.Sub(sent)
              emit(map[string]any{"q":strconv.Itoa(i),"latestRead":(i/n)%2==0,"rpc":rpc.Nanoseconds(),"total":d.Nanoseconds()})""")
        ])
        overlay = root/"probe.json"
        overlay.write_text(json.dumps({"Replace":files}))
        subprocess.run(build + ["-overlay",overlay,path],check=True)


def report(log):
    seen, client = {}, []
    for line in pathlib.Path(log).read_text(encoding="utf8").splitlines():
        v = json.loads(line)
        seen.update(v.get("probe",{}))
        if "q" in v:
            client.append(v)
    rows = []
    for c in client:
        if c["q"] not in seen:
            continue
        phase, pre, engine, handler = seen[c["q"]]
        total, rpc = c["total"], c["rpc"]
        rows.append(dict(phase=phase, normal=phase%4 in (0,3), latest=c["latestRead"],
                         total=total, rpc=rpc, handler=handler, late=total-rpc, pre=pre,
                         engine=engine, post=handler-pre-engine, outer=rpc-handler))

    def summary(group):
        def p99(k):
            return round(sorted(r[k] for r in group)[(99*len(group)-1)//100]/1e6, 3)
        slow = sorted(group,key=lambda x:x["total"],reverse=True)[:max(1,len(group)//100)]
        return dict(n=len(group),p99_ms={k:p99(k) for k in ("total","rpc","handler","engine","late")},
                    slowest_percent_ms={k:round(sum(x[k] for x in slow)/len(slow)/1e6,3)
                                       for k in ("total","late","outer","pre","engine","post")})
    for normal in [True,False]:
        for latest in [True,False]:
            group=[r for r in rows if r["normal"]==normal and r["latest"]==latest]
            print(normal,latest,summary(group))
    for phase in sorted({r["phase"] for r in rows}):
        group=[r for r in rows if r["phase"]==phase]
        print(phase,group[0]["normal"],summary(group)["p99_ms"])


if __name__ == "__main__":
    report(sys.argv[1])
