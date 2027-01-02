import json, statistics
from pathlib import Path
def report(f):
    xs=json.loads(f.read_text())
    pairs=f.stem=='pairs'
    n=[0,0]
    costs=[{},{}]
    def delta(s,key):return s[-1][key]-s[0][key]
    for a in xs:
        assert a['confirmed']==a['verify']['verified']==sum(a['per'])
        flip=int(a['label']=="reverse")
        tot=[0,0]
        for i,p in enumerate(a["per"]):tot[(i%2 if pairs else 0)^flip]+=p
        for i,c in enumerate(a["cost"]):
            n[i]+=tot[i]
            for k,v in c.items():costs[i][k]=costs[i].get(k,0)+v
        s=a['samples'][2:-1]
        req=delta(s,'sync_requests')
        count=delta(s,'sync_rounds')
        print(a["label"],tot,round(a['pps']/10000,2),round(delta(s,'file_ns')/delta(s,'file_calls')/1e6,3),round(req/count,2),round(count/(len(s)-1),2),[round(delta(s,k)/req/1e6,3) for k in ('write_append_ns','sync_wait_ns','admission_ns','slot_ns') if k in s[0]])
    print(f,n,round(100*(n[1]/n[0]-1),3))
    for c in costs:
        print(c['calls'],c['checks'],c['retries'],c['post'],{k:round(v/1e6/(c['done'] if k=='ack' else c['calls']),4) for k,v in c.items() if k in ('ack','submit','queue','pipe')})
    for k in ('file_ns','sync_publish_ns','sync_round_ns','file_calls','sync_requests','sync_rounds','sync_wait_ns','write_append_ns','admission_ns','slot_ns'):
        if k in xs[0]['samples'][0]:print(k,sum(delta(a['samples'][2:-1],k) for a in xs))
for name in ('pairs.json','single.json'):
    f=Path(__file__).parent/name
    if f.exists():report(f)
xs=json.load(open(Path(__file__).parent/'single.json'))
def fmt(a):
 samples=a['samples']
 s=samples[2:-1]
 return {k:s[-1][k]-s[0][k] for k in s[0] if k.endswith('_ns') or k in ('sync_requests','file_calls','sync_rounds')}
for label in ['normal','reverse','all']:
 a=[r for r in xs if label=='all' or label==r['label']]
 d={k:sum(fmt(r)[k] for r in a) for k in fmt(a[0])}
 c={k:sum(sum(g[k] for g in r['cost']) for r in a) for k in a[0]['cost'][0]}
 print(label,'throughput',round(statistics.mean(r['pps'] for r in a)/1e4,2),'confirmed',sum(r['confirmed'] for r in a),'calls',c['calls'],'checks',c['checks'],'retries',c['retries'],'post',c['post'])
 print('SDK',*[round(c[k]/1e6/(c['done'] if k=='ack' else c['calls']),4) for k in ('submit','queue','pipe','ack')])
 print('server',*[round(d[k]/1e6/d['sync_requests'],3) for k in ('slot_ns','admission_ns','write_append_ns','sync_wait_ns')])
 print('sync',*[round(x,3) for x in (d['sync_rounds']/16/len(a),d['sync_requests']/d['sync_rounds'],d['sync_round_ns']/1e6/d['sync_rounds'],d['sync_publish_ns']/1e6/d['sync_rounds'],d['file_ns']/1e6/d['file_calls'],d['file_ns']/d['sync_round_ns'],d['sync_round_ns']/1e9/16/len(a),d['write_append_ns']/1e9/16/len(a))])
 print('q',[(r['latest_q']['p99_ms'],r['range_q']['p99_ms']) for r in a])
