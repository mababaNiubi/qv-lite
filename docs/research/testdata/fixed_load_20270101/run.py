import sys,tempfile,json,os
from pathlib import Path
here=Path(__file__).resolve().parent
old=here.parent/'server_retry_reliability_20270101'
src=(old/'ab.py').read_text()
raw=(old/'driver.go').read_text()
drv=(raw.split('if mode == "lowload" {')[0]+'_ = supplyS\n'+(here/'load.go.txt').read_text()).replace('"runtime"','').replace('cleanClose := false','cleanClose := false; _=cleanClose')
src=src.split('if __name__')[0].replace('Path(sys.argv[1]).resolve()', 'Path.cwd()').replace('here / "runs"','root').replace('(here / "driver.go").read_text(encoding="utf-8")','drvsrc')
src=src[:src.index('        clean_mode =')]+'''
        clean_mode = True
        ok_run = False
        try:
            first_done=time.time_ns()//1000
            for i in range(duration*6+20):
                time.sleep(max(0,t0+i*.5-time.monotonic()))
                a=time.time_ns()//1000
                m=admin_http("GET","metrics")
                st=admin_http("POST","stats",{"db":"plant","table":"temperature"})["stats"]
                metrics_samples.append(dict(a=a,b=time.time_ns()//1000,cpu=server_cpu(s),rss=proc_mem(s)["rss"],stats=st,**{k:v for k,v in m.items() if k.startswith(("sync_","stream_","write_","confirmed_","quota_")) and isinstance(v,int)}))
                if proc.poll() is not None and i>=duration*2+4:
                    if not trace or not (st["Write"]["MergeRunning"] or st["Write"]["PendingPartitions"] or st["Memtables"]["Sealed"]): break
                    if time.time_ns()//1000-first_done>=30000000:break
                else:first_done=time.time_ns()//1000
            if proc.wait(timeout=15): raise RuntimeError((d/"err.log").read_text()[-800:])
        finally:
            if proc.poll() is None:proc.kill();proc.wait()
'''+src[src.index('            out_f.close()'):]
src=src[:src.index('        samples = metrics_samples')]+'''
        final["trace"]=[line.split()[1:] for line in (d/"server_stderr.log").read_text(errors="replace").splitlines() if line.startswith("STUDY ")]
        final.update(verify=vj,samples=metrics_samples,seconds=duration,rate=int(os.environ["RATE"]))
        assert final["confirmed"]==final["submitted"]==len(final["ack"])*1024
        import gzip
        with gzip.open(here/(label+".json.gz"),"wt") as f:json.dump(final,f)
        print(label,vj,final["end"]/1e6,flush=True)
        ok_run=True
'''+src[src.index('    finally:\n        if s.poll()'):]
drvsrc=drv
with tempfile.TemporaryDirectory() as tmp:
    root=Path(tmp)
    trace=os.environ.get("TRACE")=="1"
    if trace:
        from trace import overlay
        src=src.replace('["go", "build", "-o", str(out), sub]', '["go", "build",'+repr(overlay(root))+', "-o", str(out), sub]')
    exec(src)
    bins=build_tree(cur,root/"bin")
    for arg in sys.argv[1:]:
        r,t=map(int,arg.split(','))
        os.environ['RATE']=str(r*10000)
        _run_single(f'r{r}_{t}'+('_trace' if trace else ''),bins,'writer',t,50)