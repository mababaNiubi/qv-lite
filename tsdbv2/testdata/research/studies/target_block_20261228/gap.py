from pathlib import Path
import gzip
d=Path(__file__).parent
for run in ('old1','new1','new2','old2','trace'):
 for line in gzip.open(d/'raw'/(run+'.txt.gz'),'rt'):
  z=line.replace('[','').replace(']','').split()
  if not z:continue
  if z[0]=='SC':b={};q=[]
  if z[0]=='B':b[int(z[1])]=list(map(int,z[2:]))
  if z[0]=='Q':q.append(list(map(int,z[1:])))
  if z[0]!='RESULT':continue
  tail=sorted(q,key=lambda v:v[4]-v[2],reverse=True)[:12]
  nt={}
  for k in reversed(b):nt[k]=b[k][12] or nt[k+1]
  idle=sum(max(0,b[i][0]-b[i-1][11]) for i in range(2,2001))
  gap=sum(b[i][1]-b[i-1][11] for i in range(2,2001))
  post=sum(max(0,v[3]-v[2]) for v in tail if nt[v[1]]<=v[2])
  cost=sum(v[4]-v[2] for v in tail)
  print(run,z[1],'gap ms pre/post accept',round(idle/1e6),round((gap-idle)/1e6),'already%',round(post*100/cost,1),'distinct',len(set(v[1] for v in tail)),'top1%',round((tail[0][4]-tail[0][2])*100/cost))
