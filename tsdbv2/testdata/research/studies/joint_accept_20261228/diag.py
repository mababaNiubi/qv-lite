# Additional paired workload, one query admitted per 2000 rows after initial registration.
exec((__import__('pathlib').Path(__file__).with_name('build.py')).read_text())
for label in 'AB':
 f=a/(label+'.json')
 files=json.loads(f.read_text())['Replace']
 p=a/(label+'part_frame.go')
 s=p.read_text().replace('if b.seq != nil {','tIO:=monotonicNanos();if b.seq != nil {').replace('b.rawGen++\n\traw, err :=','tDec:=monotonicNanos();b.rawGen++\n\traw, err :=').replace('studyRaw+=','studyIO+=tDec-tIO;studyDec+=monotonicNanos()-tDec;studyRaw+=')
 p.write_text(s)
 s=(d/'probe.go').read_text().replace('var studyMerge','var studyIO,studyDec int64\nvar studyMerge')
 s=s.replace('stop := make(chan struct{})','tick:=make(chan struct{});live:=sh.name=="parallel"||mixed||sh.name=="revisit"')
 s=cut(s,'select {','tag := pts','if _,ok:=<-tick;!ok{return};')
 s=s.replace('check(db.WriteBatch(pts[j : j+batch]))','check(db.WriteBatch(pts[j : j+batch]));if live{tick<-struct{}{}}').replace('close(stop)','close(tick)')
 s=s.replace('lat := make','type timing struct{ns,io,dec,raw int64};var trace []timing;lat := make').replace('q := monotonicNanos()\n\t\t\t\t\tgot','studyIO,studyDec=0,0;before:=studyRaw;q := monotonicNanos()\n\t\t\t\t\tgot').replace('lat[k] = sinceNanos(q).Microseconds()','ns:=monotonicNanos()-q;lat[k]=ns/1000;trace=append(trace,timing{ns,studyIO,studyDec,studyRaw-before})')
 s=s.replace('slices.Sort(lat)','''slices.SortFunc(trace,func(a,b timing)int{return int(b.ns-a.ns)})
 for _,r:=range [][2]int{{0,6},{128,384}}{var x timing;for _,v:=range trace[r[0]:r[1]]{x.ns+=v.ns;x.io+=v.io;x.dec+=v.dec;x.raw+=v.raw};n:=int64(r[1]-r[0]);fmt.Println("TRACE",sh.name,pass,n,x.ns/n/1000,x.io/n/1000,x.dec/n/1000,x.raw/n)}
 slices.Sort(lat)''')
 p=a/(label+'diag.go')
 p.write_text(s)
 files[str(v/'engine/joint_test.go')]=str(p)
 (a/(label+'diag.json')).write_text(json.dumps({'Replace':files}))
