"""Build-only stage counters for the single-table soak, no engine runtime flags."""
import json
import pathlib
import subprocess
import tempfile
import sys

WAL_IMPORT = '"github.com/mababaNiubi/qv-lite/tsdb/wal"'
COUNTERS = """
var phases [2]atomic.Uint64
var spans [12]atomic.Uint64
var counts [12]atomic.Uint64
func ProbeStart(i int) func() {
    if i<2 { phases[i].Add(1) }
    t:=time.Now()
    return func() {
        if i<2 { phases[i].Add(1) }
        ProbeRecord(i,t)
    }
}
func ProbeRecord(i int, t time.Time){
    spans[i].Add(uint64(time.Since(t)))
    counts[i].Add(1)
}
func ProbeSample() [12][2]uint64 {
    var r [12][2]uint64
    for i:=range r{ r[i]=[2]uint64{counts[i].Load(),spans[i].Load()} }
    return r
}
func probeFile()func(){
    a,b:=phases[0].Load(),phases[1].Load()
    t:=time.Now()
    return func(){
        i:=6
        if a%2!=0||a!=phases[0].Load(){i++}
        if b%2!=0||b!=phases[1].Load(){i+=2}
        ProbeRecord(i,t)
    }
}
"""

def build_probe(build, path):
    with tempfile.TemporaryDirectory(dir="_audit") as tmp:
        root = pathlib.Path(tmp).resolve()
        files = {}

        def patch(name, edits, imports="", extra=""):
            src = pathlib.Path(name).resolve()
            text = src.read_text(encoding="utf8")
            if imports:
                head, body = text.split("\n", 1)
                if head.startswith("//go:build"):
                    head, body = text.split("package wal",1)
                    head += "package wal"
                text = head + "\nimport " + imports + "\n" + body
            for old, new in edits:
                assert text.count(old)==1, (name, old)
                text = text.replace(old, new)
            alt = root / src.name
            alt.write_text(text + extra, encoding="utf8")
            files[str(src)] = str(alt)

        patch("tsdb/wal/shared_wal.go", [
            ("j.barrier.Lock()\n\tdefer j.barrier.Unlock()\n\tj.mu.Lock()\n\terr, epoch", 
             "gate:=time.Now();j.barrier.Lock();ProbeRecord(4,gate)\n defer j.barrier.Unlock()\n j.mu.Lock()\n err, epoch"),
            ("err = j.log.syncFiles(j.log.syncSegments)", "stop:=probeFile();err = j.log.syncFiles(j.log.syncSegments);stop()"),
            ("err = disk.SyncDir(j.log.dir)", "dirStart:=time.Now();err = disk.SyncDir(j.log.dir);ProbeRecord(5,dirStart)")
        ], '"time"', COUNTERS)
        patch("tsdb/wal/wal_sync_windows.go", [
            ("f, err := openWALSyncHandle(writer)", "start:=time.Now();f, err := openWALSyncHandle(writer);ProbeRecord(10,start)"),
            ("err = f.Sync()", "start=time.Now();err = f.Sync();ProbeRecord(11,start)")
        ], '"time"')
        patch("tsdb/engine/table_commit.go", [
            ("if err := tbl.hook(StepSealed);", "defer wal.ProbeStart(0)();if err := tbl.hook(StepSealed);")
        ], WAL_IMPORT)
        patch("tsdb/engine/table_merge.go", [
            ("defer func() {\n\t\tfor _, p := range selected", "defer wal.ProbeStart(1)();defer func() {\n\t\tfor _, p := range selected")
        ], WAL_IMPORT)
        patch("tsdb/engine/api_database.go", [
            ("func (d *Database) Sync() error {", "func (d *Database) Sync() error {\n t0:=time.Now()"),
            ("for _, ch := range retiring {", "wal.ProbeRecord(2,t0);t0=time.Now();for _, ch := range retiring {"),
            ("return d.journal.sync()", "wal.ProbeRecord(3,t0);return d.journal.sync()")
        ], WAL_IMPORT)
        if "--paired" in sys.argv:
            pipeline = "--pipeline" in sys.argv
            original = "return legacy.wait(tableSync{db, table, &legacy.publishNS})" if pipeline else "return legacy.wait(db)"
            if pipeline:
                patch("internal/server/data.go", [
                    ("permit.release()", "if phase:=pairPhase.Load()%4; phase!=1 && phase!=2 {permit.release()}")
                ])
            patch("internal/server/commit.go", [
                ("return g.wait(tableSync{db, table, &g.publishNS})", """
                    if phase:=pairPhase.Load()%4; phase==1 || phase==2 {
                        """ + original + """
                    }
                    return g.wait(tableSync{db, table, &g.publishNS})""")
            ], extra="""
                // Independent queues prevent mixed membership at a phase boundary.
                var legacy syncGroup
                var pairPhase atomic.Uint64
                func pairSample(g *syncGroup)[2][4]uint64{
                    var result [2][4]uint64
                    for i,q:=range []*syncGroup{&legacy,g}{
                        result[i]=[4]uint64{q.requests.Load(),q.rounds.Load(),q.roundNS.Load(),q.waitNS.Load()}
                    }
                    pairPhase.Add(1)
                    return result
                }
            """)
        prefix = '"pair":pairSample(&s.commits),' if "--paired" in sys.argv else ""
        patch("internal/server/admin.go", [
            ('"sync_requests":', prefix + '"stages":wal.ProbeSample(),"sync_requests":')
        ], WAL_IMPORT)
        overlay = root / "profile.json"
        overlay.write_text(json.dumps({"Replace":files}))
        subprocess.run(build + ["-overlay",overlay,path],check=True)
