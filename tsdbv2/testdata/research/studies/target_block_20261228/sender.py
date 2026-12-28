# Attribute idle intervals before acceptance to the sending goroutine.
from pathlib import Path
import re,collections,gzip
d=Path(__file__).parent
for sh in ['mixed','parallel']:
 s=gzip.open(d/'raw'/(sh+'.log.gz'),'rt',encoding='utf8').read()
 (g,t,x),(_,u,y)=re.findall(r'G=(\d+) Log Time=(\d+) Task=0 Category="anchor" Message="(\d+)"',s)
 t,x,u,y=map(int,(t,x,u,y))
 rows=list(re.finditer(r'StateTransition Time=(\d+) GoID='+g+r' \w+->(\w+) Reason="([^"]*)"',s))
 b=[]
 for line in gzip.open(d/'raw/trace.txt.gz','rt'):
  if line.startswith("SC "):active=line.split()[1]==sh
  if line.startswith("B ") and active:b.append(list(map(int,line.split("[")[1].split("]")[0].split())))
 gaps=[(i[11],j[0]) for i,j in zip(b,b[1:]) if i[11]<j[0]]
 c=collections.Counter()
 k=0
 for a,h in zip(rows,rows[1:]):
  i,j=[x+(int(e[1])-t)*(y-x)//(u-t) for e in (a,h)]
  while k<len(gaps) and gaps[k][1]<=i:k+=1
  m=k
  while m<len(gaps) and gaps[m][0]<j:
   z,w=gaps[m]
   dt=max(0,min(j,w)-max(i,z))
   if dt:
    name=a[2]
    if name=='Waiting':name+=' '+a[3]+' '+' '.join(re.findall(r'/(\w+\.go:\d+)',s[a.end():a.end()+1800].split('\n\n')[0])[-4:])
    c[name]+=dt
   m+=1
 print(sh,[(k,round(v/1e6,2)) for k,v in c.most_common(7)])
