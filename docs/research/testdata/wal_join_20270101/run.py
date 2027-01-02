from pathlib import Path
here=Path(__file__).resolve().parent
base=here.parent/"writer_queue_20270101"/"probe.py"
s=base.read_text(encoding="utf8")
hook=(here/'overlay.py.txt').read_text(encoding='utf8')
s=s.replace('    ov=work/"overlay.json"\n',hook).replace('Cost [21]', 'Cost [23]')
s=s.replace('["four","eight","four"]','os.environ.get("MODES","base,join,pipe,pipe,join,base").split(",")').replace('QV_COST_SLOTS="4" if label=="four" else "8"','QV_COST_SLOTS="8",QV_PROTO=label')
s=s.replace('here/"checked.json"','here/os.getenv("OUT","results.json")').replace('    drv=(src/', '''    if "TEST" in os.environ:
        for f in ("stream","lane"):repl.pop(str(Path("client/"+f+".go").resolve()))
        overlay(Path("tsdb/engine/wal_prototype_test.go"),(here/"prototype_test.go.txt").read_text(encoding="utf8"))
        ov.write_text(json.dumps({"Replace":repl}))
        for mode in ("join","pipe"):
            sp.run(["go","test","-overlay",str(ov),"-race","-count=1","-run",os.getenv("FILTER","."),"./tsdb/engine","./tsdb/wal","./internal/server"],env=dict(os.environ,QV_PROTO=mode),check=True)
        return
    drv=(src/''')
import os
if "CROSS" in os.environ:
    os.environ.update(MODES="cross",OUT="cross.json")
    s=s.replace("Cost [23]","Cost [24]")
    s=s.replace('    ov=work/', '''    for k,v in repl.items():
        f=Path(v)
        z=f.read_text(encoding="utf8")
        if f.name=="engine_table_write.go":
            z=patch(z,'mode != "join"', 'os.Cost[23].Load()!=1')
        if f.name=="server_admin.go":
            z=patch(z,'case "GET status":','case "GET status": if s.commits.requests.Load()>1 {i:=crossCount.Add(1);if i>=3 && i<43{os.Cost[23].Store(int64("01101001"[(i-3)/5]-48))}};')
            z=patch(z,'"actual_slots":','"cross_i":crossCount.Load(),"durable":s.commits.confirmedRows.Load(),"actual_slots":')
            z+=chr(10)+'var crossCount atomic.Int64'
        f.write_text(z,encoding="utf8")
    ov=work/''')
    s=s.replace('("actual_slots","costs"', '("cross_i","durable","actual_slots","costs"').replace("20, 0 if","46, 0 if")
exec(compile(s,str(base),"exec"))
