from measure import *
import measure
def make(t):
    parts=[]
    measure.compileq=lambda root,v,a:parts.append(a)
    build(t,0)
    a=parts[0].replace('"io"','"io";"math/rand";"strconv"')
    a=a.replace('if mode == "query" {','if mode=="rand"{mb,_:=strconv.Atoi(os.Args[4]);opts.FrameCacheBytes=mb<<20};if mode=="query"{')
    body="""
    if mode=="rand"{
      d,e:=db.Open(dir,opts);ck(e)
      rng:=rand.New(rand.NewSource(701266))
      ids:=rng.Perm(len(lines));order:=make([]int,0,len(ids))
      for _,i:=range ids{if len(lines[i])>0{order=append(order,i)}}
      count:=min(512,len(order)/2);assert(count>0)
      starts:=make([]int,len(lines));for _,i:=range order{starts[i]=rng.Intn(max(1,len(lines[i])-63))}
      for phase:=0;phase<3;phase++{
       list:=order[:count];if phase==2{list=order[count:2*count]}
       rng.Shuffle(count,func(i,j int){list[i],list[j]=list[j],list[i]})
       lat:=make([]int64,count);returned:=0
       engine.Hits.Store(0);engine.Miss.Store(0);engine.Compressed.Store(0)
       runtime.ReadMemStats(&before)
       for j,id:=range list{
        v:=lines[id];a,b:=0,len(v);lo,hi:=int64(0),int64(math.MaxInt64)
        if os.Args[5]=="move"{a=starts[id];b=min(len(v),a+64);lo=v[a].Tms;hi=v[b-1].Tms}
        start:=ticks();u,e:=d.QueryFloat("m",tags[id],lo,hi)
        lat[j]=(ticks()-start)*1000000000/freq;ck(e);assert(len(u)==b-a)
        for k,x:=range u{assert(x.Tms==v[a+k].Tms&&math.Float64bits(x.V)==math.Float64bits(v[a+k].V))}
        returned+=len(u)
       }
       runtime.ReadMemStats(&after);slices.Sort(lat)
       m[[]string{"cold","repeat","new"}[phase]]=[]uint64{uint64(lat[count/2]),uint64(lat[count*95/100]),engine.Hits.Load(),engine.Miss.Load(),engine.Compressed.Load(),(after.TotalAlloc-before.TotalAlloc)/uint64(count),uint64(returned)}
      }
      ck(d.Close());emit();return
    }
    """
    a=a.replace('d, e = db.Open(dir, opts)\n\tck(e)\n\tparts',body+'d, e = db.Open(dir, opts)\n\tck(e)\n\tparts')
    assert 'rng:=' in a
    p=t/'part_reader.go'
    s=p.read_text()
    s=s.replace('val := values(c)\n\t\tfor i, t := range ts {','val := values(c)\n\t\tif p.kind==columncodec.Float64 && reserve{dst=slices.Grow(dst,len(ts))}\n\t\tfor i, t := range ts {',1)
    assert '&& reserve' in s
    p.write_text(s.replace('"fmt"','"fmt";"os"')+'\nvar reserve=os.Getenv("RESERVE")=="1"\n')
    compileq(t,'base',a)
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);make(t)
    for n in ['field','bdg']:
        print(query(t,n,'base','write'),flush=True)
        os.environ['RESERVE']='1';print(query(t,n,'base','check'),flush=True)
        for typ in ['move','line']:
            plans=[(4,0),(16,0),(64,0),(4,1),(64,1)]
            for rep in range(2):
                for mb,rv in (plans if not rep else reversed(plans)):
                    os.environ['RESERVE']=str(rv)
                    x=json.loads(subprocess.check_output([t/'base.exe','rand',path(n),t/n,str(mb),typ]))
                    with (h/'random.jsonl').open('a') as f:print(json.dumps(dict(panel=n,typ=typ,mb=mb,rv=rv,rep=rep,**x)),file=f)
            print(n,typ,flush=True)
