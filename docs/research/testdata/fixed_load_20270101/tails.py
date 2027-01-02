from pathlib import Path
import gzip,json,math
from bisect import bisect_left,bisect_right
from collections import Counter
def p99(v):return round(sorted(v)[math.ceil(.99*len(v))-1]/1000,2) if v else None
for f in sorted(Path(__file__).parent.glob("r*.json.gz")):
 d=json.load(gzip.open(f))
 s=d["samples"]
 r,t=d['rate'],d['seconds']
 a,b,c,l=[sorted(d[k]) for k in ['entered','sent','ack','prev']]
 peak,i=max((min(len(c),math.ceil(min(x,t*1e6)*r/1024000000))-j,j) for j,x in enumerate(c))
 h=min(c[i],t*1e6)
 def debts(x):
    n=math.ceil(x*r/1024000000)
    return [round((min(n,len(c))-bisect_left(k,x))*1024/10000,3) for k in (a,b,c)]
 print(f.name,'peak time/arrived minus started/submitted/confirmed',round(h/1e6,3),debts(h))
 print('confirmed rate lower/upper /10k',*[round(bisect_right(k,t*1e6)*1024/t/1e4,2) for k in (c,l)])
 print('p99 handling/with errors infinite, failures')
 for qs in [d['queries'][::2],d['queries'][1::2]]:
    print(p99([z-y for x,y,z,e in qs if not e]),p99([z-x if not e else math.inf for x,y,z,e in qs]),sum(e for *_,e in qs))
 print('poll gap p99',p99([j-i for j,i in zip(d["ack"],d["prev"])]))
 print('whole run max sealed',max(x["stats"]["Memtables"]["Sealed"] for x in s),'last sample relative to ACK',(s[-1]["b"]-d["start"]-d["end"])/1e6)
 print('last',*[s[-1]["stats"]["Write"][k] for k in 'UncommittedRows MergeRunning PendingPartitions MergeInputRows MergeReencodedRows'.split()])
 trace=d.get("trace",[])
 for key in ['part','seal','flush','query']:
    events=[((int(y)-d['start']-int(z))/1e6,int(z)/1e6) for k,y,z in trace if k==key and int(y)>d["start"]]
    if events:print(key,len(events),round(sum(y for x,y in events),3),sorted(events,key=lambda i:-i[1])[:5])
 if trace:
    print(Counter(filter(None,d['reasons'])))
    print('query overlap: count/errors/p99')
    for key in ['part','seal']:
        windows=[(int(y)-d['start']-int(z),int(y)-d['start']) for k,y,z in trace if k==key]
        qs=[(z-x,e) for x,y,z,e in d['queries'] if any(i<=x<=j for i,j in windows)]
        print(key,len(qs),sum(e for _,e in qs),p99([v for v,e in qs if not e]))