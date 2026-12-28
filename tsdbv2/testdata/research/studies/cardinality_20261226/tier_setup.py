from pathlib import Path
h=Path(__file__).parent
m=h/'tier';m.mkdir(exist_ok=True)
s=(h/'run.py').read_text().replace("h=Path(__file__).resolve().parent","h=Path(__file__).resolve().parent\nbase=h.parent").replace("str(h.parent/'three_way","str(base.parent/'three_way").replace("src=(h.parent/","src=(base.parent/").replace(" mp.write_text", " mp.write_text")
s=s.replace("main=q[:", """mp=t/'map.json';o=json.loads(mp.read_text());f=b.c.parent/'engine'/'table_merge.go'
 g=f.read_text(encoding='utf8').replace('package engine','package engine\\nimport (clock2 "time";at2 "sync/atomic")',1).replace('selected = slices.Clone(selected)','started:=clock2.Now();defer func(){MergeTime.Add(clock2.Since(started).Nanoseconds())}();selected = slices.Clone(selected)')+'\\nvar MergeTime at2.Int64\\n'
 (t/f.name).write_text(g,encoding='utf8');o['Replace'][str(f)]=str(t/f.name);mp.write_text(json.dumps(o))
 main=q[:""")
(m/'run.py').write_text(s)
s=(h/'body.txt').read_text().replace('4000000','1000000').replace('db.Point,2000','db.Point,1000').replace('return float64(10000','if arg[0]==\'j\'{z:=uint32(i)*2654435761;z^=z>>16;return float64(z%100000)/100};return float64(10000')
s=s.replace('id:=func','stamp:=func(i int)int64{u:=T+int64(i/k)*1000000;if arg[0]==\'j\'{u+=int64(i%k)};return u};id:=func')
for a in ('i','r','lo','last'):
 s=s.replace('T+int64('+a+'/k)*1000000','stamp('+a+')')
s=s.replace('u:=stamp(i)','u:=T+int64(i/k)*1000000').replace('N-4*k','N-min(4,N/k)*k').replace('last-3*k','last-(min(4,N/k)-1)*k')
s=s.replace('time.Sleep(time.Until(start.Add(time.Duration(i/2000)*10*time.Millisecond)))','').replace('if (i+2000)%500000==0','if (i+1000)%125000==0{ck(d.Flush("m"));pc,e:=d.PartCount("m");ck(e);if i+1000<N{assert(pc==(i+1000)/125000)}};if (i+1000)%500000==0')
s=s.replace('ck(d.Sync());p,e:=','ck(d.Sync());for engine.MergeTime.Load()==0&&time.Since(start)<60*time.Second{time.Sleep(time.Millisecond)};m["mergeMS"]=float64(engine.MergeTime.Load())/1e6;p,e:=')
(m/'body.txt').write_text(s)
