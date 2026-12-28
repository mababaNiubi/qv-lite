import json,sys,statistics
from pathlib import Path
h=Path(__file__).parent
for folder in sys.argv[1:] or ['.']:
 out=['# 固定预算结果','','AB 两轮顺序相反。P50/P95 为两轮分位数均值（µs），读取、膨胀、复制和分配为每请求 B。混合热点分配含穿插扫描，其他列排除扫描。','','|面板|阶段|策略|P50|P95|读B|解压B|缓存复制B|读取倍数|分配B|帧读次数|run命中|峰值计费B|','|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
 for p in sorted((h/folder).glob('*.jsonl')):
    a=[json.loads(s) for s in p.read_text().splitlines()]
    for k in dict.fromkeys(x['phase'] for x in a):
        assert len({x['points'] for x in a if x['phase']==k})==1
        for m in sorted(set(x['p'] for x in a)):
            z=[x for x in a if x['phase']==k and x['p']==m]
            assert len(z)==2 and z[0]['counts']==z[1]['counts'],(p,k,m)
            x=z[0];c=x['counts'];n=x['ops']
            t=[round(statistics.mean(y[j] for y in z)/1000,1) for j in ['p50','p95']]
            r=[p.stem,k,chr(65+m),*t,*[round(v/n) for v in c[:3]],round(c[0]/(16*x['points']),2),round(statistics.mean(y['alloc'] for y in z)),c[5],c[4],x['charge']]
            out.append('|'+'|'.join(map(str,r))+'|')
            if k in ['cold','repeat','slide','new','mixedHot','line2']:print(*r[:5],r[8])
 (h/folder/'tables.md').write_text('\n'.join(out)+'\n',encoding='utf8')
