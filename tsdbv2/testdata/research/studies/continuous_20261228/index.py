from pathlib import Path
import subprocess,os
h=Path(__file__).resolve().parent
s=(h/'main.go').read_text(encoding='utf8')
s=s.replace('type pool struct {','type pool struct {\n fast []*[256]uint32').replace('v := p.pages[id>>8]', 'if idx:=id>>8; int(idx)<len(p.fast) && p.fast[idx]!=nil{return p.view(p.fast[idx][id&255])};v := p.pages[id>>8]')
s=s.replace('if len(os.Args) > 1 && os.Args[1] == "pin"', 'if len(os.Args)>1 && os.Args[1]=="index"{indexCheck();return};if len(os.Args) > 1 && os.Args[1] == "pin"')
s+='''
func indexCheck(){
fmt.Println("k rows extraB map_ns direct_ns direct_ns map_ns")
for _,v:=range [][2]int{{100000,8},{100000,2},{280000,1},{1000000,1}}{
 k,n:=v[0],v[1];t:=fresh(2)
 for j:=0;j<n;j++{for i:=1;i<=k;i++{t.p.add(uint32(i),R{TS:int64(j),Word:uint64(i)})}}
 dir:=make([]*[256]uint32,k/256+1)
 for i:=range dir{dir[i]=t.p.pages[uint32(i)].arr}
 if t.cost()+int64(cap(dir))*8>limit{panic("budget")}
 fmt.Print(k," ",n," ",cap(dir)*8)
 buf:=make([]R,0,n)
 for _,direct:=range []bool{false,true,true,false}{
  t.p.fast=nil;if direct{t.p.fast=dir}
  for i:=1;i<=k;i++{buf=t.read(uint32(i),buf,n);if len(buf)!=n{panic("len")};for j,r:=range buf{if r.Word!=uint64(i)||r.TS!=int64(j){panic("value")}}}
  start:=tick()
  for j:=0;j<262144;j++{buf=t.read(uint32(j*7919%k+1),buf,n)}
  fmt.Printf(" %.2f",float64(tick()-start)*1e9/float64(hz)/262144)
 }
 fmt.Println()
}
}
'''
import tempfile
with tempfile.TemporaryDirectory(dir=h) as tmp:
    f=Path(tmp)/'index.go'
    f.write_text(s,encoding='utf8')
    print(subprocess.check_output(['go','run',f,'index'],env=dict(os.environ,CGO_ENABLED='0',GOMAXPROCS='4')).decode(),end='')
