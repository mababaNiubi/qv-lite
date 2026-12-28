import json,statistics
from pathlib import Path
from collections import Counter
h=Path(__file__).parent
data={}
for p in sorted(h.glob('*.json')):
 a=json.loads(p.read_text())
 x=Counter({k:v for k,v in a.items() if type(v) in (int,float)})
 assert 'allZero' in x
 x['nonpart']=x['bytes']-x['qvp']
 x['envelope']=x['qvp']-x['raw']+x['frameSave']
 x['groups']=x['raw']-x['time']-x['value']
 x['headers']=x['value']-sum(x[k] for k in 'low ans gridMask repair direct step'.split())
 x['gain']=x['lowGain']+x['widthGain']+x['otherGain']
 x['optimistic']=x['oracle']+max(0,x['otherGain'])
 x['flag']=(x['segments']+7)//8
 x['wal']=sum(z[0] for k,z in a['files'].items() if '/wal/' in k)
 data[p.stem]=x
real=[p for p in data if p not in ('mixed','edge')]
assert len(real)==11
for key,panels in [('11库',real),('去两大库',[p for p in real if p not in ('field','bdg')])]:
 x=Counter()
 for p in panels:x.update(data[p])
 data[key]=x
def pct(x,k):return 100*x[k]/x['bytes']
assert data['11库']['bytes']==53072125
lines=['# 逐库账本','', '除 % 外单位 B，统计量按字节四舍五入。末两行按字节合计，排除 mixed 与 edge。各列定义见研究记录。']
for keys in ['n bytes disk wal nonpart envelope groups time value frameSave','low ans direct step repair gridMask headers segments tiles','allZero% lowZero% ansZero% directZero% stepZero% repairZero%','lowGain widthGain otherGain gain% optimistic% flag%']:
 ks=keys.split();lines+=['','|库|'+'|'.join(ks)+'|','|---|'+'---:|'*len(ks)]
 for p,x in data.items():
  lines+=['|'+p+'|'+'|'.join(f'{pct(x,k[:-1]):.3f}' if k.endswith('%') else f'{x[k]:,.0f}' for k in ks)+'|']
for k in ['gain','optimistic','flag','allZero']:
 z=[pct(data[p],k) for p in real];print(k,min(z),statistics.median(z),max(z),sum(v>0 for v in z))
print(data['11库'])
(h/'tables.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
