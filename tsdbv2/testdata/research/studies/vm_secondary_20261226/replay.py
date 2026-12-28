from pathlib import Path
import subprocess,tempfile,sys,os
h=Path(__file__).parent.resolve()
a=(h/'frame.go').read_text().replace('var raws [][]byte','var raws, payloads [][]byte').replace('raws = append','payloads=append(payloads,a[i+13:i+n]);raws = append')
a=a[:a.index('for _, k :=')]+"""
var encs []*zstd.Encoder
for _,level:=range []zstd.EncoderLevel{zstd.SpeedDefault,zstd.SpeedFastest}{
 z,e:=zstd.NewWriter(nil,zstd.WithEncoderLevel(level),zstd.WithEncoderConcurrency(1),zstd.WithWindowSize(1<<20),zstd.WithLowerEncoderMem(true),zstd.WithZeroFrames(true));ck(e);encs=append(encs,z)
}
sel:=make([]int,len(raws));ds:=make([][]byte,len(raws));amb,forcedFast:=0,0
for i,r:=range raws{
 hits:=0
 for j,z:=range encs{v:=z.EncodeAll(r,nil);if len(v)>=len(r){v=r}
 if bytes.Equal(v,payloads[i]){if hits==0{sel[i]=j};hits++}}
 if hits==0{panic("frame")};if hits==2{amb++};forcedFast+=sel[i]
}
result["amb"]=amb;result["forcedFast"]=forcedFast
reps:=max(3,16000000/raw)
for _,k:=range []string{"current1","fast1","fast2","current2"}{
 run:=func(){for i,r:=range raws{j:=sel[i];if k[0]=='f'{j=1};ds[i]=encs[j].EncodeAll(r,ds[i][:0])}}
 run();t:=time.Now();for range reps{run()};enc:=time.Since(t).Seconds()/float64(reps)
 var buf []byte
 d:=map[string]any{"enc":enc}
 for _,gate:=range []bool{false,true}{
 size,reads:=0,0
 name:="all";if gate{name="gate"}
 keep:=make([]bool,len(raws))
 for i,r:=range raws{v:=ds[i];p,e:=dec.DecodeAll(v,buf[:0]);ck(e);if !bytes.Equal(p,r){panic("decode")};buf=p
 keep[i]=len(v)<len(r)&&(!gate||len(r)>=128&&10*len(v)<=9*len(r));if keep[i]{size+=len(v);reads++}else{size+=len(r)}}
 t=time.Now();for range reps{for i,v:=range ds{if keep[i]{buf,e=dec.DecodeAll(v,buf[:0]);ck(e)}}}
 d[name]=map[string]any{"size":size,"reads":reads,"dec":time.Since(t).Seconds()/float64(reps)}
 }
 result[k]=d
}
""" +a[a.index('f, e := os.Create'):]
os.environ.update(GOTOOLCHAIN='go1.27.4',CGO_ENABLED='0',GOMAXPROCS='1')
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 p=h/'replay_tmp.go'
 try:
    p.write_text(a)
    subprocess.run(['go','build','-o',t/'replay.exe',p],check=True)
 finally:p.unlink()
 for folder in sys.argv[1:]:
    f=Path(folder)
    subprocess.run([t/'replay.exe',h/(f.name.removesuffix('budget0')+'.replay.json'),*f.rglob('*.qvp')],check=True)

