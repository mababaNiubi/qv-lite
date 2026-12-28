import json,statistics as st
from pathlib import Path
root=Path(__file__).resolve().parent/'check'
out=['|面板|阶段|策略|读B/次|解压B/次|复制B/次|分配B/次|P50 µs|P95 µs|并发QPS 两轮|','|---|---|---|---:|---:|---:|---:|---:|---:|---|']
for f in sorted(root.glob('*.jsonl')):
 rows=list(map(json.loads,f.read_text().splitlines()))
 for ph in dict.fromkeys(x['phase'] for x in rows):
  for p,label in zip([6,8,14,15],'GJLM'):
   a=[x for x in rows if x['phase']==ph and x['p']==p]
   if len(a)!=2:continue
   v=[round(st.mean(x['counts'][k]/x['ops'] for x in a)) for k in range(3)]+[round(st.mean(x['alloc'] for x in a))]+[round(st.mean(x[k] for x in a)/1000,1) for k in ('p50','p95')]
   out.append('|'+ '|'.join(map(str,[f.stem,ph,label,*v,('/'.join(str(x['qps']) for x in a) if ph=='parallel' else '-')]))+'|')
(root/'tables.md').write_text('\n'.join(out)+'\n',encoding='utf8')

