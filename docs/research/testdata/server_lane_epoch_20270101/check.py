"""Run from repo root: python check.py <baseline root> writer,multi"""
from pathlib import Path
import tempfile,subprocess,sys,json,os
here=Path(__file__).resolve().parent
src=here.parent/"server_retry_reliability_20270101"
reverse=os.getenv("QV_REVERSE")=="1"
kill=sys.argv[2]=="throttlekill"
def patch(s,a,b):
    if s.count(a)!=1: raise ValueError(a)
    return s.replace(a,b)
with tempfile.TemporaryDirectory() as work:
    p=Path(work)
    ab=(src/"ab.py").read_text(encoding="utf8")
    driver=(src/"driver.go").read_text(encoding="utf8")
    env=dict(os.environ)
    env.pop("QV_PAIR_ONLY",None)
    env.pop("QV_AB_OUT",None)
    if not kill:
        if reverse:
            ab=patch(ab,"for label, bins in seq:", "for label, bins in seq[2:]+seq[:2]:")
        ab=patch(ab,'"writer": 45','"writer": 20')
        driver=patch(driver,'supplyS = 45','supplyS = 20')
        driver=patch(driver,'supplyS+38','supplyS+1')
    else:
        # Instrument only the test driver. Hold a live Writer after real
        # 429 admission refusal until the parent has killed its own server.
        env["QV_PAIR_ONLY"]="current"
        lane=Path("client/lane.go").resolve()
        instrumented=patch(lane.read_text(encoding="utf8"),'import (','import (\n "os"; "bytes"; "fmt"')
        instrumented=patch(instrumented,'pb.retryCount++', '''pb.retryCount++
                if base:=os.Getenv("QV_CONFIRMED_OUT"); base!="" && bytes.Contains(pb.buf,[]byte("live-")) && len(l.active)>0 && l.active[0].Confirmed()>0 {
                    if f,e:=os.OpenFile(base+".refused",os.O_CREATE|os.O_EXCL|os.O_WRONLY,0600); e==nil {
                        fmt.Fprintln(f,l.active[0].Confirmed(),pb.retryCount)
                        f.Close()
                        for i:=0;i<1000;i++{
                            if _,e:=os.Stat(base+".killed");e==nil{break}
                            time.Sleep(10*time.Millisecond)
                        }
                    }
                }''')
        (p/"lane.go").write_text(instrumented,encoding="utf8")
        (p/"overlay.json").write_text(json.dumps({"Replace":{str(lane):str(p/"lane.go")}}))
        ab=patch(ab,'"build", "-o", str(drv)','"build", "-overlay", str(here/"overlay.json"), "-o", str(drv)')
        i=ab.index('                kill_at =')
        j=ab.index('                try:\n                    rc = proc.wait',i)
        ab=ab[:i]+"""                event=Path(str(confirmed_path)+'.refused')
                while not event.exists() or not event.stat().st_size:
                    if proc.poll() is not None or time.monotonic()-t0>20:
                        if proc.poll() is None:
                            proc.kill()
                            proc.wait()
                        raise RuntimeError("no live 429 with confirmed prefix")
                    time.sleep(.005)
                s.kill()
                s.wait(timeout=15)
                Path(str(confirmed_path)+'.killed').touch()
                prefix,retries=map(int,event.read_text().split())
                print("429 retry held at kill:",prefix,retries,flush=True)
"""+ab[j:]
        ab=patch(ab,'summary = {','summary = {"held_writer_confirmed":prefix,"retry_count":retries,')
        ab=patch(ab,'seq = [("current", c_bins)]','seq = [("current", c_bins)]*2')
        driver=patch(driver,"time.Sleep(7 * time.Second)","time.Sleep(12 * time.Second)")
        driver=patch(driver,"const supplyTotalS = 28.0","const supplyTotalS = 14.0")
    (p/"driver.go").write_text(driver,encoding="utf8")
    (p/"ab.py").write_text(ab,encoding="utf8")
    subprocess.run([sys.executable,"-X","utf8",str(p/"ab.py"),*sys.argv[1:]],env=env,check=True)
    results=json.loads((p/"ab_summary.json").read_text())
    assert all(r['confirmed']==r['verify']['verified'] for r in results)
    (here/("kill.json" if kill else "reverse.json" if reverse else "perf.json")).write_text(json.dumps(results,indent=2))
