from pathlib import Path
from collections import Counter
import json, statistics
h=Path(__file__).resolve().parent
def read(k):
    d=json.loads((h/(k+'.json')).read_bytes())
    x,y=d['write'],d['read']
    assert len(d['queries'])==x['readUS'][0] and x['parts']==y['parts']
    assert y['checks']==512 if k.endswith('mixed') else y['window'][2]==2048
    return d
def row(*items):
    lines.append('| '+' | '.join(map(str,items))+' |')
cases=['dense','mixed','churn']
lines=['# 逐请求与写线程测量','','## 诊断轮','','四类依次为无在途、无同线、有同线但时间窗外、命中时间窗。慢指屏障 ≥1 ms。时间为各请求累加毫秒，包含并发重叠。','','| 输入 | 范围 | 四类次数 | 首次拿锁 | 检查 | 至目标完成 | 完成至恢复 |','|---|---|---|---:|---:|---:|---:|']
for case in cases:
    queries=read('diag_'+case)['queries']
    for label,items in [('全体',queries),('慢',[q for q in queries if q['Exit']-q['Enter']>=1000000])]:
        sums=[0]*4
        cnt=Counter(q['Kind'] for q in items)
        for q in items:
            a,b,c,e,g=(q[k] for k in ('Enter','Lock','Checked','Ready','Exit'))
            assert bool(e)==bool(q['Kind'])
            if not e:e=c
            assert a<=b<=c<=e<=g
            sums=[u+v for u,v in zip(sums,[b-a,c-b,e-c,g-e])]
        row(case,label,' / '.join(str(cnt[i]) for i in range(4)),*(round(i/1e6,2) for i in sums))
lines+=['','## 原精度子帧','','每格为每帧折算 ns/点的中位数与全部抽样点的加权平均。拆环合计按同一帧求和后计算。','','| 输入 | 拆环帧/原帧 | 内存行 | WAL 收集 | 子帧输出 | 拆环合计 | 原循环 |','|---|---:|---:|---:|---:|---:|---:|']
def cost(a,i):
    v=[sum(r[1:]) if i==0 else r[i] for r in a]
    return f'{statistics.median(x/r[0] for x,r in zip(v,a)):.2f} / {sum(v)/sum(r[0] for r in a):.2f}'
for case in cases:
    c=read('diag_'+case)['cost']
    a,b=c['Split'],c['Base']
    row(case,f'{len(a)} / {len(b)}',*(cost(a,i) for i in (1,2,3,0)),cost(b,1))
lines+=['','## 无扫描对照','','读写与屏障单位为毫秒。双写读耗时含结果核验。','','| 输入 | 方式 | 读次数 | 读 P50 | 读 P99 | 屏障 P99 | 写批 P99 | 至关闭 s | CPU s | 峰值 MiB |','|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
for case in cases+['churn2']:
    for mode in ['plain','fence']:
        d=read(mode+'_'+case)
        x=d['write']
        waits=sorted(q['Exit']-q['Enter'] for q in d['queries'])
        row(case,mode,len(waits),*(round(v,3) for v in (x['readUS'][1]/1000,x['readUS'][3]/1000,waits[len(waits)*99//100]/1e6,x['batchUS'][3]/1000,x['total'],x['cpu'],x['peak']/1048576)))
(h/'tables.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
