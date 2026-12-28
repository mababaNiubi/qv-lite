import json,statistics as stats
from pathlib import Path
h=Path(__file__).parent
rows=[json.loads(line) for line in (h/'budget_replay.jsonl').read_text().splitlines()]
assert len(rows)==36
print('# 固定文件交错重测\n\n三版本分别新写一次，逐位验证后保留各自物理文件，按六种顺序轮换重开和预热。表中为六轮中位，分版本的 P50/P95 单位均为微秒，变化为同轮 P50 比值的中位数。\n')
print('|面板|窗口|V2 P50/P95|融合版 P50/P95|保守版 P50/P95|对 V2|对融合版|比融合版快的轮数|')
print('|---|---|---:|---:|---:|---:|---:|---:|')
for name in ['hourly-mixed','hourly-strict']:
    for key in ['short','moving','long']:
        data={(x['v'],x['r']):x['query'][key] for x in rows if x['panel']==name}
        assert len(data)==18 and len({v[2] for v in data.values()})==1
        row=[name,key]
        for v in ['v2','fused','budget']:
            row.append('/'.join(f'{stats.median(data[v,i][k] for i in range(6))/1000:.2f}' for k in [0,1]))
        for v in ['v2','fused']:
            ratios=[data['budget',i][0]/data[v,i][0]-1 for i in range(6)]
            row.append(f'{stats.median(ratios):+.1%}')
        print('|'+'|'.join(row)+f'|{sum(x<0 for x in ratios)}/6|')

