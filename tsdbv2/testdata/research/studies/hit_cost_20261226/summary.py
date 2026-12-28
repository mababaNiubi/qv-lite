from pathlib import Path
import json,statistics as st
h=Path(__file__).resolve().parent
rows=list(map(json.loads,(h/'rotate/check/parking.jsonl').read_text().splitlines()))
out=['|policy|QPS median|P50 ns|P95 ns|wait ns|wins over J|paired QPS relative to J|','|---|---:|---:|---:|---:|---:|---:|']
assert len(rows)==50 and all(x['counts'][5]==0 for x in rows)
for p in [6,8,10,11,14]:
 def get(k):return sorted([r for r in rows if r['p']==k],key=lambda x:x['rep'])
 a=get(p);b=get(8)
 vals=[round(st.median(x[k] for x in a)) for k in ('qps','p50','p95','waitNS')]
 ratio=[x['qps']/y['qps'] for x,y in zip(a,b)]
 out.append('|'+ '|'.join(map(str,[p,*vals,sum(x>1 for x in ratio),round(st.median(ratio),3)]))+'|')
print('\n'.join(out))
(h/'rotate/result.md').write_text('\n'.join(out)+'\n')
