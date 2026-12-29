from pathlib import Path
import sys
lines=Path(__file__).with_name((sys.argv[1] if len(sys.argv)>1 else "rolling")+".txt").read_text().splitlines()
ticks=[list(map(int,x.split()[1:15])) for x in lines if x.startswith("T ")]
disk=[list(map(int,x.split()[2:])) for x in lines if x.startswith("files ")]
exp=[list(map(int,x.split()[1:])) for x in lines if x.startswith("expire ")]
print("expires",len(exp),exp[-1],"retired",sum(x[2] for x in exp))
for i in range(0,360,60):
    rows=ticks[i:i+60]
    if not rows:break
    print(i+60,"peaks",*map(max,zip(*rows)),"disk",*map(max,zip(*disk[i:i+60])),
          "lag",max(max(j*2000000-t[1],0) for j,t in enumerate(rows,i+1)))
print(*lines[-9:],sep="\n")

slow=[list(map(int,x.split()[1:])) for x in lines if x.startswith("slow ")]
if slow:
    services=[x for x in slow if x[2]>20000]
    overlap=[x for x in services if any(x[1]<=e[4]*1000 and x[1]+x[2]>=e[3]*1000 for e in exp)]
    print("events",len(slow),"services",len(services),"overlap",len(overlap),"max",max(slow,key=lambda x:x[2]))
