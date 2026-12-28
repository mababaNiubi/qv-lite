from report import *
def readcsv(path):
    with (here/path).open(encoding='utf-8-sig') as f:
        return {(r['panel'],r['size']):{k:int(v) for k,v in r.items() if k!='panel'} for r in csv.DictReader(f)}
v=readcsv('full.csv')
t=readcsv('full_bz.csv')
assert v.keys()==t.keys() and len(v)==4
old=json.loads((here.parent/'compression_gap_20261223/go_hybrid_results.json').read_bytes())['panels']
A,B=[],[]
for n,k in sorted(v):
    r=v[n,k]
    u=t[n,k]
    assert (u['points'],u['blocks'])==(r['points'],r['blocks'])
    N=r['points']
    base=old[n]['value_bz2_bytes']
    A.append([n,k,N,r['blocks'],*[pct(r[i],N) for i in ('line','hit','near')],pct(r['hit'],r['line']),pct(r['near'],r['hit'])])
    B.append([n,k,r['bytes'],12*r['blocks'],u['bytes'],base,ratio(r['bytes'],N),ratio(u['bytes'],N),pct(r['bytes']-u['bytes'],u['bytes']),pct(r['bytes']-base,base)])
lines=table('全量重复','面板|块长|点|块|整线重复%|块内重复%|近16占点%|保留%|近16占块内重复%',A)+table('全量值流','面板|块长|B总字节|其中头|同块文本字节|旧分组文本字节|B/点|同块文本/点|对同块%|对旧分组%',B)
(here/'full.md').write_text('\n'.join(lines),encoding='utf8')
