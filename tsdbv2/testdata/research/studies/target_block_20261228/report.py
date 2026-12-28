from pathlib import Path
import re,gzip,json,bisect,collections
d=Path(__file__).parent.resolve()
a=d.parents[4]/"bin/audit"/d.name
def read(name):
 p=d/"raw"/(name+".gz")
 if not p.exists():
  with gzip.open(p,"wb") as f:f.write((a/name).read_bytes())
 return gzip.open(p,'rt',encoding='utf8')
def sched(sh):
 ids={};anchors=[];ev=collections.defaultdict(list)
 for l in read(sh+'.log'):
  if 'Category="' in l:
   g,t,c,v=re.search(r'G=(\d+) Log Time=(\d+).*Category="(.*?)" Message="(.*?)"',l).groups()
   if c=='actor':ids[v]=g
   if c=='anchor':anchors.append((int(t),int(v)))
  if ' GoID=' in l and 'StateTransition' in l:
   m=re.search(r'Time=(\d+) GoID=(\d+) \w+->(\w+)',l)
   if m:ev[m[2]].append((int(m[1]),m[3]))
 (t,x),(u,y)=anchors
 out={}
 for name,g in ids.items():
  seq=ev[g];out[name]=[(x+(i-t)*(y-x)//(u-t),x+(j-t)*(y-x)//(u-t),s) for (i,s),(j,_) in zip(seq,seq[1:])]
 return out
def overlap(x,y,i,j):return max(0,min(y,j)-max(x,i))
def ms(t):return round(t/1e6,3)
def fmt(c):return {k:ms(v) for k,v in c.items()}
report={}
for run in ['old1','new1','new2','old2','trace']:
 for l in read(run+'.txt'):
  z=l.split()
  if not z:continue
  if z[0]=='SC':sh=z[1];B={};Q=[]
  if z[0]=='B':B[int(z[1])]=list(map(int,l.split('[')[1].split(']')[0].split()))
  if z[0]=='Q':Q.append(tuple(map(int,l.replace('[','').replace(']','').split()[1:])))
  if z[0]!='RESULT':continue
  assert len(B)==2000 and len(Q)==1200
  spans=[];tot=collections.Counter();notif={};last=B[1][0];ds=[]
  for k in reversed(B):
   if B[k][12]:nt=B[k][12]
   notif[k]=nt
  for k,b in B.items():
   assert b[:12]==sorted(b[:12]) and b[11]<=notif[k]
   for i,j,label in [(last,b[1],'gap')]+list(zip(b[1:11],b[2:12],'prep append decl sharedLock crc segmentLock write post publish settle'.split())):
    spans.append((i,j,label,k));tot[label]+=j-i
   last=b[11]
  ends=[v[1] for v in spans]
  assert ends==sorted(ends)
  tail=sorted(Q,key=lambda q:q[4]-q[2],reverse=True)[:12]
  phase=collections.Counter();target=collections.Counter();events=sched(sh) if run=='trace' else {}
  states=collections.Counter()
  for r,k,x,y,end,lag in tail:
   t=notif[k];b=B[k]
   phase['wake']+=y-max(x,t)
   phase['read']+=end-y
   phase['later']+=overlap(x,y,b[11],t)
   for i,j,label,h in spans[bisect.bisect_right(ends,x):]:
    if h>k or i>=y:break
    dt=overlap(x,y,i,j)
    phase[label]+=dt
    target['prior' if h<k else 'dispatch' if label=='gap' else 'own']+=dt
   for role in events:
    if role not in ('writer','r'+str(r%4)):continue
    for i,j,s in events[role]:
     dt=overlap(x,min(t,y),i,j) if role=='writer' else overlap(max(x,t),y,i,j)
     if dt:states[role[0]+s]+=dt
  assert sum(phase.values())==sum(q[4]-q[2] for q in tail)
  dur=sum(tot.values())
  p99=lambda fn:ms(sorted(map(fn,Q))[1188])
  allstates=collections.Counter()
  for i,j,s in events.get('writer',[]):allstates[s]+=overlap(B[1][0],last,i,j)
  row=dict(pub=int(z[13]),p99=p99(lambda q:q[4]-q[2]),e2e=p99(lambda q:q[4]-q[2]+q[5]*1000),two=sum(not b[13] for b in B.values()),total=fmt(tot),tail=fmt(phase),location=fmt(target),tailStates=fmt(states),states=fmt(allstates))
  report[run+sh]=row
  def pct(c):return [round(100*v/sum(c.values()),1) for v in c.values()]
  print(run,sh,row['pub'],row['p99'],row['e2e'],row['two'],pct(tot),pct(phase),fmt(target))
  if states:print(fmt(states),fmt(allstates))
(d/'results.json').write_text(json.dumps(report,indent=2))
