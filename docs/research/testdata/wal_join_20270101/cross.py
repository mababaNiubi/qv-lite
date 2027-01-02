from pathlib import Path
import json
r=json.loads(Path(__file__).with_name('cross.json').read_text())[0]
assert r["confirmed"]==r["verify"]["verified"]
print(r['confirmed'],r['latest_q'],r['range_q'])
s={a['cross_i']:a for a in r['samples']}
for j in range(8):
 k=3+j*5
 a,b=s[k+1],s[k+5]
 c=[v-u for u,v in zip(a["costs"],b["costs"])]
 p=b["durable"]-a["durable"]
 d=lambda key:b[key]-a[key]
 print(j,a['costs'][23],c[21],round(p/40000,2),round((c[11]+c[16])*1e6/p,2),round((c[12]+c[17])/1000/p,4),round(d("file_ns")/d("file_calls")/1e6,2),round(c[6]/1000/p,4),round(d('s_cpu')*1e9/p,1))
for mode in (0,1):
 intervals=[(s[i+1],s[i+5]) for i in range(3,43,5) if s[i]['costs'][23]==mode]
 def total(k):return sum(b[k]-a[k] for a,b in intervals)
 def cost(k):return sum(b["costs"][k]-a["costs"][k] for a,b in intervals)
 pts=total("durable")
 print(mode,pts,pts/160000,(cost(11)+cost(16))*1e6/pts,(cost(12)+cost(17))/1e3/pts,cost(6)/1e3/pts,total("s_cpu")*1e9/pts,total("file_ns")/total("file_calls")/1e6,total("sync_wait_ns")/total("sync_requests")/1e6, cost(2)/total("sync_requests")/1e6)
