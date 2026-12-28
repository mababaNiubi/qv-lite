from pathlib import Path
import json
d=Path(__file__).resolve().parent
exec((d.parent/"seal_growth_20261228/build.py").read_text(encoding="utf8"))
s=probe.read_text(encoding="utf8")
i=s.index("for k := 0; ; k++")
j=s.index("tag :=",i)
s=s[:i]+"""var service, waits,lag,response,early,late []int64
for k:=0;k<600;k++{
due:=start.Add(time.Duration(k)*time.Millisecond)
time.Sleep(time.Until(due))
delay:=time.Since(due).Microseconds()
"""+s[j:]
s=s.replace("_, e := db.Query","got, e := db.Query").replace("log = append(log, sample{monotonicNanos() - q, studyWait})", """cost:=(monotonicNanos()-q)/1000
service=append(service,cost);waits=append(waits,studyWait/1000);lag=append(lag,delay);response=append(response,cost+delay)
if len(got)<=sh.rows/2{early=append(early,cost-studyWait/1000)}else{late=append(late,cost-studyWait/1000)}
log=append(log,sample{cost*1000,studyWait})
}
for i,x:=range [][]int64{service,waits,lag,response,early,late}{slices.Sort(x);if len(x)>0{fmt.Println("FIX",i,len(x),x[len(x)/2],x[len(x)*99/100],x[len(x)-1])}""")
p=a/"fixed.go"
p.write_text(s,encoding="utf8")
files[str(v/"engine/joint_test.go")]=str(p)
(a/"fixed.json").write_text(json.dumps({"Replace":files}))
