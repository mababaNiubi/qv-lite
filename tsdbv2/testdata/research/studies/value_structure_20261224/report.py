import json,random
from pathlib import Path
from collections import Counter
here=Path(__file__).resolve().parent
def table(title,head,rows):
    return ['## '+title,'','|'+head+'|','|'+'---|'*(head.count('|')+1)]+['|'+'|'.join(str(round(x,2)) if isinstance(x,float) else str(x) for x in row)+'|' for row in rows]+['']
A,B,C,D,E=[],[],[],[],[]
for f in sorted(here.glob('*.json')):
    name=f.stem
    data=json.loads(f.read_bytes())
    g=data['groups']
    c=Counter()
    for row in g:c.update({k:v for k,v in row.items() if k!='sids'})
    if not data['held']:
        base=json.loads((here.parent/'reading_bwt_20261224/sample.json').read_bytes())[name]
        assert c['orig']==sum(r['orig'] for r in base['samples'])
    A.append([name,'新' if data['held'] else '全',len(g),c['n'],100*c['distinct']/c['n'],*[c[k]/c['n'] for k in ('raw','orig','S','split','column','digits','chars','alias','iid','mixed')]])
    def pct(n,d):return 100*n/d if d else '-'
    B.append([name,*[pct(c[k]-c['S'],c['S']) for k in ['split','column','digits','chars','mixed']],pct(c['iid']-c['alias'],c['iid']),pct(c['columnDistinct'],c['n'])])
    C.append([name,c['test'],*[pct(c[k+t],c['test']) for t in ['factor','cover','miss'] for k in ['local','random']]])
    if name not in ('field','bdg'):continue
    for k in ('S','column','digits','chars'):
        D.append([name,k,c[k],pct(c[k+'zero'],c[k+'zero']+c[k+'nonzero']),c[k+'nonzeroBits']/8,c[k+'zeroBits']/8])
    rng=random.Random(223)
    draws=[rng.choices(g,k=len(g)) for _ in range(1000)]
    for k,j,den in [('split','S','S'),('column','S','S'),('digits','S','S'),('chars','S','S'),('iid','alias','iid'),('localfactor','randomfactor','test'),('randommiss','localmiss','test')]:
        dist=sorted(pct(sum(r[k]-r[j] for r in draw),sum(r[den] for r in draw)) for draw in draws)
        E.append([name,k+'−'+j,pct(c[k]-c[j],c[den]),dist[25],dist[974]])
lines=table('实测 B/点','面板|样本|流|点|不同值占比 %|文本|原序|S|拆分|逐位|混数字|混字符|代号|独立|跨线',A)+table('相对 S 增幅 %，最后两列另计','面板|拆分|逐位|混数字|混字符|跨线|代号比独立省 %|逐位后不同值占比 %',B)+table('变化预测 %，成对列依次为近期与随机错配','面板|变化数|两倍内|错配|覆盖|错配|大偏差|错配',C)+table('实际码流','面板|变换|字节|MTF 零率 %|非零码 B|零码 B',D)+table('流重采样区间，前五行百分比，后两行百分点（每面板）','面板|差|实测|下界|上界',E)
(here/'tables.md').write_text('\n'.join(lines),encoding='utf8')
