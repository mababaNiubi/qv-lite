"""Report paired phases and per-request latency in ms. Never subtract quantiles."""
import json, statistics, math
from pathlib import Path
import gzip, sys
def pct(a,p=.99):
    return sorted(a)[math.ceil(len(a)*p)-1]
def r(x): return round(x,3)
def mean(a): return r(statistics.mean(a))
root=Path(__file__).resolve().parent
paced = "--paced" in sys.argv
path=root/("paced.jsonl" if paced else "stage.jsonl")
with (path.open("rt",encoding="utf8") if path.exists() else gzip.open(str(path)+".gz","rt",encoding="utf8")) as f:
    rows=[json.loads(l) for l in f]
assert rows[-1]["verified"]==next(d["confirmed"] for d in rows if d.get("final"))
choices=[6,1] if paced else [1024,4096]
server=[d for d in rows if "at" in d]
queries={int(k):v for d in server for k,v in d["probe"]["queries"].items()}
phases=[d for d in rows if "phase" in d and d["phase"]<8]
def mode(i):return choices[[0,1,1,0,1,0,0,1][i]]
def stats(ixs):
    w=[d for d in phases if d["phase"] in ixs]
    assert len(w)==(1 if paced else 12)*len(ixs) and all(d["submitted"]==d["durable"] and d["error"]=="<nil>" for d in w)
    total=sum(d["durable"] for d in w)
    nr=sum(d["rpc"][0] for d in w)
    s=[(server[3*i+2],server[3*i-1] if i else None) for i in ixs]
    def delta(f):return sum(f(z)-(f(a) if a else 0) for z,a in s)
    def d(k):return delta(lambda z:z[k])
    def stage(i,j=1):return delta(lambda z:z["stages"][i][j])
    rounds=d("rounds")
    count=d("requests")
    sec=len(ixs)*15
    handler=delta(lambda z:z["probe"]["handler"])
    rpc=sum(d["rpcNS"] for d in w)/nr
    return {k:r(v) for k,v in dict(Mpts=total/sec/1e6,points=total,rcpts=nr,obs=count,batch=total/nr,
      requestsPerRound=count/rounds,roundsPerSec=rounds/sec,pointsPerRound=total/rounds,
      rounds=rounds,active=d("sync")/sec/1e9,wallRound=d("sync")/rounds/1e6,
      publish=d("publish")/rounds/1e6,lock=stage(4)/rounds/1e6,
      files=sum(stage(i) for i in range(6,10))/rounds/1e6,
      fopen=stage(10)/rounds/1e6,fsync=stage(11)/rounds/1e6,nfile=stage(11,0),
      overlapPercent=100*sum(stage(i,0) for i in range(7,10))/sum(stage(i,0) for i in range(6,10)),
      commits=stage(0,0),merges=stage(1,0),
      rpc=rpc/1e6,handler=handler/count/1e6,wait=d("wait")/count/1e6,append=d("append")/count/1e6,wireAndOther=(rpc-handler/count)/1e6,
      earlyPercent=sum(d["early"] for d in w)*100/nr,
      cpuServer=d("cpu")/sec,cpuClient=delta(lambda z:z["client"]["cpu"])/sec,
      cpuNsPt=(d("cpu")+delta(lambda z:z["client"]["cpu"]))*1e9/total).items()}
def reads(ixs,op):
    a=[]
    for q in rows:
        if "q" not in q or q["latestRead"]!=op or (q["q"]+50)//750 not in ixs:continue
        a.append(q)
    ok=[q for q in a if q["q"] in queries]
    def split(q):
        pre,eng,h=queries[q["q"]]
        return [v/1e6 for v in (q["total"],q["total"]-q["rpc"],q["rpc"]-h,pre,eng,h-pre-eng,q["wrote"],q["first"]-q["wrote"],q["rpc"]-q["first"])]
    x=[split(q) for q in ok]
    x.sort(reverse=True)
    return dict(success=len(a),paired=len(x),scheduled=sum(1 for i in range(5950) if (i//12)%2==int(not op) and (i+50)//750 in ixs),
       p50=r(pct([v["total"]/1e6 for v in a],.5)),p99=r(pct([v["total"]/1e6 for v in a])),
       p99rpc=r(pct([v["rpc"]/1e6 for v in a])),
       tailMean=list(map(mean,zip(*x[:math.ceil(len(x)/100)]))))
for i in range(8):
    v=stats([i])
    if paced:
        z=next(d for d in phases if d["phase"]==i)
        print("paced",z["endTime"],z["lateSource"],z["planned"],z["rpc"],z["delivery"])
        a,b=server[3*i],server[3*i+2]
        print("during final 10s inc. status jitter, other CPU cores",r((b["syscpu"]-a["syscpu"]-b["cpu"]+a["cpu"]-b["client"]["cpu"]+a["client"]["cpu"])/(b["stamp"]-a["stamp"])))
    print(i,mode(i),{k:v[k] for k in ("Mpts","batch","wallRound","publish","files","cpuServer","cpuClient")})
for m in choices:
    ix=[i for i in range(8) if mode(i)==m]
    print(m,stats(ix))
    w=[d for d in phases if d["phase"] in ix]
    for k in (["rpc","delivery","planned","lateSource"] if paced else ["rpc","delivery"]):
        a=[z[k][3] for z in w]
        print(k,"median of per writer phase p99",statistics.median(a),min(a),max(a))
    for op in (True,False):print("latest" if op else "scan",reads(ix,op))
for i in range(6,10):
    a,b=server[-1]["stages"][i]
    print("file",i,a,r(b/a/1e6) if a else 0)
for k in ("rss","handles","mem","cache"):
    a=[v[k] for v in server]
    print(k,a[0],max(a),a[-1])
print("goroutines",max(s["probe"]["threads"] for s in server))
print("client rss",max(s["client"]["rss"] for s in server))
print("negative traces",sum(1 for q in rows if "q" in q and (q["wrote"]<0 or q["first"]<0)))
for d in rows:
    if d.get("final") or "verified" in d or "stall" in d or "restart" in d:print(d)

print("boundary: rows/call, end only?, transport, Mpts/s, CPU ns/point, B/point, points/round (zero for end only), ms/round, publish ms/round, round duty, 429, run Mpts/s, external cores")
from collections import defaultdict
groups=defaultdict(list)
for l in (root/("repeat.log" if "--repeat" in sys.argv else "boundary.log")).read_text().splitlines():
 if "stage=" in l:
  m=dict(x.split("=") for x in l.split() if '=' in x)
  groups[m['n'],m['staged'],m['kind']].append(m)
for k,g in sorted(groups.items()):
 def s(n):return sum(float(x[n]) for x in g)
 print(*k, *[round(x,3) for x in (s("points")/s("us"),s("cpu_ms")*1e6/s("points"),s("alloc")/s("points"),s("points")/s("rounds") if s("rounds") else 0,s("sync_us")/max(s("rounds"),1)/1e3,s("publish_us")/max(s("rounds"),1)/1e3,s("sync_us")/s("us"),s("rejected"))],[round(float(x["points"])/float(x["us"]),3) for x in g],[x["othercores"] for x in g])
