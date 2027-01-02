from pathlib import Path
import json,statistics
rows=json.loads(Path(__file__).with_name("results.json").read_text())
def metrics(a):
 x,y=a["samples"][2],a["samples"][-2]
 c=[v-u for u,v in zip(x["costs"],y["costs"])]
 d={k:y[k]-x[k] for k in x if type(x[k]) in (int,float)}
 n=d['sync_requests']
 w=c[11]+c[16]
 t=c[12]+c[17]
 # Whole-run write density: last status before kill divided by confirmed points.
 # The frame counters include a warmup and unconfirmed tail.
 z=a['samples'][-1]['costs']
 ack=a['cost'][1]
 assert a["confirmed"]==a["verify"]["verified"]
 return dict(pps=a['pps']/1e4,confirmed=a['confirmed'],WperM=(z[11]+z[16])*1e6/a['confirmed'],secPerM=(z[12]+z[17])/1e3/a['confirmed'],w_us=t/w/1e3,write_per_req=t/n/1e3,build_per_req=c[8]/n/1e3,block_per_req=c[6]/n/1e3,queue=c[2]/n/1e6,sync=d["file_ns"]/d["file_calls"]/1e6,wait=d['sync_wait_ns']/n/1e6,ack=ack['ack']/ack['done']/1e6,L=a['latest_q']['p99_ms'],R=a['range_q']['p99_ms'],ok=a['latest_q']['ok']+a['range_q']['ok'],rss=a['rss_peak_mb'],cpu=a['srv_cpu_s']*1e9/a['confirmed'],join=c[21],pipe=c[22])
for label in ('base','join','pipe'):
 group=[metrics(a) for a in rows if a['label']==label]
 if not group:continue
 print(label)
 for k in group[0]:
    v=[r[k] for r in group]
    print(k,*(round(i,4) for i in v),round(statistics.mean(v),4))
print(sum(a['confirmed'] for a in rows))
