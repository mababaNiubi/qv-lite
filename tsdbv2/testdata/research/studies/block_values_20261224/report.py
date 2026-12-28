from pathlib import Path
from collections import Counter
import json
here=Path(__file__).resolve().parent
def load():
    for f in sorted(here.glob('*.json')):
        d=json.loads(f.read_bytes())
        for k in ('256','1024','4096'):
            c=Counter()
            for row in d['groups']:
                c.update(row['sizes'][k])
                c['whole']+=row['whole']
            yield f.stem,k,c
def ratio(a,b):return round(a/b,3) if b else '-'
if __name__=='__main__':
    for n,k,c in load():
        print(n,k,c['n'],*[ratio(c[a],c['n']) for a in ('full','line','hit','near','whole','bz')],ratio(c['hit'],c['line']),ratio(c['bits'],c['digits']))
import csv,random
def table(title,header,rows):
    return ['## '+title,'','|'+header+'|','|'+'---|'*(header.count('|')+1)]+['|'+'|'.join(map(str,row))+'|' for row in rows]+['']
def pct(a,b):return round(100*a/b,2) if b else '-'
def report():
    stats={}
    with (here/'results.csv').open(encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            key=r['panel'],r['size'],r['mode'],int(r['group'])
            assert key not in stats
            stats[key]=Counter({a:int(r[a]) for a in ('points','blocks','bytes','rawblocks','side','encns','decns')})
    A,B,C,D=[],[],[],[]
    for n,k,c in load():
        groups=json.loads((here/(n+'.json')).read_bytes())['groups']
        N=c['n']
        A.append([n,k,N,c['blocks'],pct(c['full'],N),pct(c['line'],N),pct(c['hit'],N),pct(c['hit'],c['line']),pct(c['near'],N),c['digits'],ratio(c['bits'],c['digits'])])
        modes=[]
        for m in ('1','2'):
            v=Counter()
            for j,g in enumerate(groups):
                row=stats[n,k,m,j]
                assert row['points']==g['sizes'][k]['n'] and row['blocks']==g['sizes'][k]['blocks']
                v.update(row)
            modes.append(v['bytes'])
            C.append([n,k,m,v['bytes'],12*c['blocks'],v['side'],v['rawblocks'],ratio(v['bytes']-12*c['blocks'],N)])
        a,b=modes
        B.append([n,k,*[ratio(x,N) for x in (c['whole'],c['bz'],a,b)],pct(b-a,a),pct(b-c['bz'],c['bz']),pct(b-c['whole'],c['whole'])])
        if n in ('field','bdg'):
            rng=random.Random(424)
            draws=[rng.choices(range(len(groups)),k=len(groups)) for _ in range(1000)]
            for t in ('repeat','vsBz','vsA'):
                pairs=[]
                for j,g in enumerate(groups):
                    u=g['sizes'][k]
                    if t=='repeat':pairs.append((u['hit'],u['line']))
                    else:
                        den=u['bz'] if t=='vsBz' else stats[n,k,'1',j]['bytes']
                        pairs.append((stats[n,k,'2',j]['bytes']-den,den))
                d=sorted(pct(sum(pairs[i][0] for i in draw),sum(pairs[i][1] for i in draw)) for draw in draws)
                D.append([n,k,t,d[25],d[974]])
    lines=table('重复与分布','面板|块长|点|块|满块点%|整线重复%|块内重复%|保留%|近16占点%|测试数字数|bit/数字',A)+table('值块 B/点','面板|块长|旧分组文本|同块文本|A|B|B对A%|B对同块%|B对旧分组%',B)+table('原型实际字节','面板|块长|模式|总 B|头 B|例外 B|回退块|去头 B/点',C)+table('流重采样区间 %','面板|块长|指标|下|上',D)
    (here/'tables.md').write_text('\n'.join(lines),encoding='utf8')
if __name__=='__main__':report()
