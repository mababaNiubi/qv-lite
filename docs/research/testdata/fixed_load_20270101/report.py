import gzip,json,math,statistics
from pathlib import Path
from bisect import bisect_right
def pct(x,p=.99):
    return round(sorted(x)[math.ceil(len(x)*p)-1],2) if x else None
def report(f):
    d=json.load(gzip.open(f))
    t,r=d['seconds'],d['rate']
    a,b,c,l=[d[k] for k in ['entered','sent','ack','prev']]
    due=[i*1024000000//r for i in range(len(c))]
    qs=d['queries']
    from collections import Counter
    print(Counter(filter(None,d.get('reasons',[]))))
    print(f.stem,len(c)*1024,d['end']/1e6-t,d['verify'],len(qs),sum(q[3] for q in qs))
    def lat(x,y):return [pct([(i-j)/1000 for i,j in zip(x,y)],p) for p in [.5,.99]]
    print('late,append,post,lower,total',lat(a,due),lat(b,a),lat(c,b),lat(l,due),lat(c,due))
    print('latest/range/late',*[lat([i[2] for i in h],[i[0] for i in h]) for h in [[q for q in part if not q[3]] for part in [qs[::2],qs[1::2]]]],lat([i[1] for i in qs],[i[0] for i in qs]))
    sa,sb,sc=map(sorted,[a,b,c])
    def debt(x):
        n,m,o=[bisect_right(h,x*1e6) for h in [sa,sb,sc]]
        return [round(i*1024/1e4,2) for i in [min(len(c),math.ceil(x*r/1024))-n,n-m,m-o,o]]
    print('debt/10k',*[debt(t*i/4) for i in range(1,5)])
    s=[]
    for x in d['samples']:
        u=(x['b']-d['start'])/1e6
        y=x['stats']
        if 0<u<t:s.append(dict(x,**y,**y['Write'],u=u))
    print('server max',*[max(x[k] for x in s) for k in ['rss','UnpublishedRows','UncommittedRows','WALRetainedBytes','stream_inflight_points','sync_pending_points','PendingPartitions']])
    print('end',*[s[-1][k] for k in ['Commits','Merges','MergeInputRows','MergeReencodedRows','CommittedRows','MemoryWaits','WALWaits','quota_rejections','sync_errors']])
    rows=[]
    order=sorted(range(len(b)),key=b.__getitem__)
    for x,y in zip(s,s[1:]):
        def delta(k):return y[k]-x[k]
        h=[(v-u)/1000 for u,_,v,e in qs if x['u']*1e6<=u<y['u']*1e6 and not e]
        if not h:continue
        rounds=max(1,delta('sync_rounds'))
        i,j=bisect_right(sb,x['u']*1e6),bisect_right(sb,y['u']*1e6)
        post=[(c[k]-b[k])/1000 for k in order[i:j]]
        rows.append(dict(post=post,merge=x['MergeRunning'] or y['MergeRunning'] or delta('Merges')>0,flush=delta('CommittedRows')>0,
        sync=delta('sync_round_ns')/1e6/rounds,pub=delta('sync_publish_ns')/1e6/rounds,req=delta('sync_requests'),rounds=rounds,
        append=delta('write_append_ns')/1e6/max(1,delta('sync_requests')),wait=delta('sync_wait_ns')/1e6/max(1,delta('sync_requests')),
        rate=delta('sync_confirmed_points')/delta('u')/1e4,cpu=delta('cpu')/delta('u'),q=h))
    def show(name,w):
        if w:print(name,len(w),*[round(statistics.mean(i[k] for i in w),2) for k in 'rate cpu req rounds append wait sync pub'.split()],pct([v for i in w for v in i['q']]),pct([v for i in w for v in i['post']]))
    show('all',rows)
    print('quarters: peak debt, peak SDK, max uncommitted, merges, merge input/M, hot merge fraction')
    for j in range(4):
        w=[x for x in s if t*j/4<x['u']<=t*(j+1)/4]
        print(max(round((x['u']*r-bisect_right(sc,x['u']*1e6)*1024)/10000,2) for x in w),max(debt(x['u'])[2] for x in w),max(x['UncommittedRows'] for x in w),w[-1]['Merges'],round(w[-1]['MergeInputRows']/1e6,1),round(statistics.mean(x['MergeRunning'] for x in w),2))
    print('tail',*[s[-1][k] for k in ['UncommittedRows','MergeRunning','PendingPartitions']], 'sample ms',pct([(x['b']-x['a'])/1000 for x in s]))
    for k in ['merge','flush','sync','pub']:
        z=sorted(rows,key=lambda i:i[k])
        j=sum(not i[k] for i in z) if k in ['merge','flush'] else int(len(z)*.8)
        show(k+'-',z[:j]);show(k+'+',z[j:])
for f in sorted(Path(__file__).parent.glob('r*.json.gz')):report(f)