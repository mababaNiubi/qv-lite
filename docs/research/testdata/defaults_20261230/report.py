from pathlib import Path
from statistics import mean
root=Path(__file__).parent
results={}
for f in sorted(root.glob("*.txt")):
    lines=f.read_text().splitlines()
    assert lines[-1]=="PASS", f
    data={v.split()[0]:v.split()[1:] for v in lines if v.strip()}
    length,alloc,wal,n,_=map(int,data["S"])
    q=[list(map(int,v.split()[1:])) for v in lines if v.startswith("Q ")]
    results[f.stem]=(length,alloc,n,wal,int(data["drain"][0]),int(data["T"][2]),int(data["read_us"][0]),max(x[3] for x in q),max(x[4] for x in q))
print("name bytes allocated rows WAL drain_ms CPU_ms read_us service_P99_us planned_P99_us")
for k,v in results.items():
    print(k,*v)
print("rows",sum(x[2] for x in results.values()))
for runs in ("12","34","5"):
    for mode in ("long","near","noise"):
        avg=[]
        for variant in "AB":
            series=[results[variant+i+mode] for i in runs]
            avg.append([mean(v) for v in zip(*series)])
        print(runs,mode,*(round(100*(b/a-1),2) for a,b in zip(*avg)))
