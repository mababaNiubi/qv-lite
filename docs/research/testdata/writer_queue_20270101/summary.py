from pathlib import Path
import json
def summarize(a):
    x,y=a["samples"][2],a["samples"][-2]
    d={k:y[k]-x[k] for k in x if isinstance(x[k],(int,float))}
    c=[j-i for i,j in zip(x["costs"],y["costs"])]
    n=d['sync_requests']
    b=c[7]
    w=c[12]+c[17]
    assert a["confirmed"]==a["verify"]["verified"]
    def show(title,*values): print(title,*(round(v,4) for v in values))
    show(x.get("actual_slots",8),a["confirmed"],a["pps"]/10000,n,b)
    show("ms/req: slots append convert lock queue wakes lookup budget other",d["slot_ns"]/n/1e6,d["write_append_ns"]/n/1e6,*[c[i]/n/1e6 for i in (0,1,2)],c[3]/n,c[4]/n/1e6,c[5]/n/1e6,(d["write_append_ns"]-sum(c[:3])-c[4]-c[5])/n/1e6)
    show("block seconds; ms/block: total build publish journalLock Write residual",c[6]/1e9,*[t/b/1e6 for t in [c[6],c[8],c[9],c[10],w,c[6]-c[9]-c[8]]])
    for i in (11,16):
        show("sync busy "+str(i==16)+" count ms bytes slowN slowMS(total)",c[i],c[i+1]/c[i]/1e6,c[i+2]/c[i],c[i+3],c[i+4]/1e6)
    show("file ms; receipt wait; client ACK; Latest/Range p99",d["file_ns"]/d["file_calls"]/1e6,d["sync_wait_ns"]/n/1e6,a["cost"][1]["ack"]/a["cost"][1]["done"]/1e6,a["latest_q"]["p99_ms"],a["range_q"]["p99_ms"])
for file in ('results.json','checked.json'):
    print(file)
    for a in json.loads(Path(__file__).with_name(file).read_text()):
        # First run nominal "four" was also eight; server didn't inherit env.
        summarize(a)
