from pathlib import Path
from collections import Counter
import json
h=Path(__file__).resolve().parent
M=1048576
def peak(events):
    amount=high=0
    for ts,delta in sorted(events):
        amount+=delta
        high=max(high,amount)
    assert amount==0
    return round(high/M,2)
def ms(v):
    a=sorted(v)
    if not a:return []
    return [round(a[i]/1e6,4) for i in (len(a)//2,len(a)*99//100,-1)]
out={}
for f in h.glob('trace_*.json'):
    if f.stem=='summary':continue
    x,y,tables,spans,before,after,cp=json.loads(f.read_bytes())
    d=out[f.stem]={}
    ts=[t for t in tables if t['Seal']]
    assert len(ts)==x['stats']['Commits'] and all(t['Seal']<=t['Start']<=t['Detach']<=t['Commit']<=t['End'] for t in ts)
    d['rows']=x['stats']['Seals']['Rows']
    d['counts']=Counter(s['Kind'] for s in spans)
    assert d['counts']['query']==x['readUS'][0]
    for t in ts:t['totalTime']=t['End']
    d['phasesMS']={b:ms(t[b]-t[a] for t in ts) for a,b in [('Seal','Start'),('Start','Detach'),('Detach','Commit'),('Commit','End'),('Seal','totalTime')]}
    d['holdMS']={kind:ms(s['End']-s['Begin'] for s in spans if s['Kind']==kind) for kind in d['counts']}
    d['sizeMiB']=[round(fn(t['Bytes'] for t in ts)/M,2) for fn in (min,max)]
    d['oldRowMinBytes']=[s['IDs'][1]*16 for s in spans if s['Kind']=='moved']
    d['peaks']={}
    for kind in ['query','merge','both']:
        stretches=[]
        for t in ts:
            end=max([t['Commit']]+[s['End'] for s in spans if s['Kind'] in ('query','merge') and kind in (s['Kind'],'both') and t['ID'] in s['IDs']])
            if end>t['Commit']:stretches.append((t['ID'],round((end-t['Commit'])/1e6,4)))
            t[kind]=end
        d[kind]=stretches
    for a,b in [('Seal','Start'),('Seal','Commit'),('Commit','End'),('Commit','query'),('Commit','merge'),('Commit','both'),('Seal','total'),('End','extra')]:
        events=[]
        for t in ts:
            end=max(t['End'],t['both']) if b in ('total','extra') else t[b]
            events.extend([(t[a],t['Bytes']),(end,-t['Bytes'])])
        d['peaks'][a+'-'+b]=peak(events)
    d['releasedWeakMiB']=round(max(sum(tables[i]['Bytes'] for i in (c[2] or []) if 0<tables[i]['End']<=stamp and tables[i]['both']<=stamp) for stamp,c in cp)/M,2)
    d['gc']=[[round(v[0]/M,2),len(v[2] or []),v[3]] for v in [before,after]]
    print(f.stem,d)
(h/'summary.json').write_text(json.dumps(out,indent=1))
