from pathlib import Path
import os,subprocess,json
h=Path(__file__).resolve().parent
o=Path('bin/audit/slot_cost_20261228').resolve()
o.mkdir(parents=True,exist_ok=True)
cfg=o/'overlay.json'
cfg.write_text(json.dumps({'Replace':{str(Path('tsdbv2/internal/memtable/slot_test.go').resolve()):str(h/'slot.in')}}))
subprocess.run(['go','test','-count=1','-overlay',cfg,'-run','^TestSlotCost$','-v','./tsdbv2/internal/memtable'],env=dict(os.environ,CGO_ENABLED='0',GOMAXPROCS='4',SLOT_RESULT=str(h/'results.txt')),check=True)

d=(h/'slot.in').read_text()
d=d.replace('"dense", "reserved", "gap", "shuffle", "repeat", "medium", "long"', '"dense","addr","ids","shuffle"')
d=d.replace('if mode == "shuffle" {','if mode != "dense" {').replace('m := New(0)', '''if mode=="addr"{for i,j:=range order{ss[j].ID=uint32(i+1)}}
if mode=="ids"{for i,j:=range order{ss[i].ID=uint32(j+1);order[i]=i}}
m := New(0)''')
d=d.rstrip()[:-1]+'''
for _,n:=range []int{4,32,512,1792}{
 k:=1000;if n<=32{k=40000}
 src,dst:=make([][]Row,k),make([][]Row,k)
 for j:=range src{src[j]=make([]Row,n);dst[j]=make([]Row,n+1);for i:=range src[j]{src[j][i].TS=int64(j+i+1);dst[j][i].TS=-1}}
 runtime.GC()
 start:=tick()
 for j:=range src{copy(dst[j],src[j])}
 elapsed:=tick()-start
 for j:=range src{if !slices.Equal(src[j],dst[j][:n]){t.Fatal(j)}}
 fmt.Fprintln(w,"copy",n,k,float64(elapsed)*1e9/float64(hz)/float64(k))
}
}'''
(o/'extra.go').write_text(d)
cfg.write_text(json.dumps({'Replace':{str(Path('tsdbv2/internal/memtable/slot_test.go').resolve()):str(o/'extra.go')}}))
subprocess.run(['go','test','-count=1','-overlay',cfg,'-run','^TestSlotCost$','-v','./tsdbv2/internal/memtable'],env=dict(os.environ,CGO_ENABLED='0',GOMAXPROCS='4',SLOT_RESULT=str(h/'extra.txt')),check=True)
