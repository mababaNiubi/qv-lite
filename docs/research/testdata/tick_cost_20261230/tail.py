# Same physical frames, same cache. Only the tick-set reader changes.
from pathlib import Path
import json,subprocess as sp,os,tempfile
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
c=Path('tsdb/columncodec').resolve()
rep=json.loads((w/'costC.json').read_text())['Replace']
def add(name,s):
 f=w/('tail_'+name)
 f.write_text(s)
 rep[str(c/name)]=str(f)
s=(d/'prior.go.txt').read_text()
add('prior.go','package columncodec\nimport ("encoding/binary";"math";"math/bits")\nvar Prior bool\n'+s[s.index('func readTickSet'):].replace('readTickSet','priorRead'))
add('frame_ticks_decode.go',(c/'frame_ticks_decode.go').read_text().replace('case frameSet:',"case frameSet: if Prior{priorRead(r,dst,lo,hi,q,scale);return}"))
import sys
scratch="scratch" in sys.argv
if scratch:
 s=(c.parent/'engine/table_query.go').read_text().replace('len(srcs) > 0 && p.more != nil','len(srcs) > 0 && p.more != nil && !columncodec.Prior').replace('import (','import ("github.com/mababaNiubi/qv-lite/tsdb/columncodec"\n')
 assert '!columncodec.Prior' in s
 (w/'tail_query.go').write_text(s)
 rep[str(c.parent/'engine/table_query.go')]=str(w/'tail_query.go')
else:
 rep[str(c.parent/'engine/table_query.go')]=str(w/'prior_query.go')
 (w/'prior_query.go').write_bytes(sp.check_output(['git','show','767df80:tsdb/engine/table_query.go']))
m=w/'tail.json'
m.write_text(json.dumps(dict(Replace=rep)))
os.environ.update(GOMAXPROCS='4',CGO_ENABLED='0')
src=(w/'cost.go').read_text().replace('import (','import ("github.com/mababaNiubi/qv-lite/tsdb/columncodec"\n')
src=src.replace('for k, ws := range [][]win{short, long, moving} {','''for k, ws := range [][]win{short, long, moving} {
 for round,label:=range "BCCBCBBC"{
 columncodec.Prior=label=='B'
 var pre,post runtime.MemStats;runtime.ReadMemStats(&pre)
 begin:=cpu()''')
src=src.replace('m[[]string{"short", "long", "moving"}[k]] = []int64{lat[256], lat[486], int64(count)}','''elapsed:=cpu()-begin
 runtime.ReadMemStats(&post)
 m[fmt.Sprintf("%s%d%c",[]string{"short","line","move"}[k],round,label)]=[]int64{lat[256],lat[486],lat[506],int64(count),int64(elapsed*1000),int64(post.NumGC-pre.NumGC),int64(post.TotalAlloc-pre.TotalAlloc)}
 }''')
(w/'tail.go').write_text(src)
exe=w/'tail.exe'
sp.run(['go','build','-overlay',m,'-o',exe,w/'tail.go'],check=True)
for name in ['field-20m','bdg-2017']:
 with tempfile.TemporaryDirectory(dir=w) as td:
  path=w/(name+'.bin')
  for mode in ['write','query','check']:
   obj=json.loads(sp.check_output([exe,mode,path,Path(td)/'fresh']))
   (d/(('scratch-' if scratch else '')+name+'.'+mode+'.json')).write_text(json.dumps(obj,indent=2)+'\n')
   if mode=='query':
    for k in ['short','line','move']:
     for b in 'BC':
      x=[v for key,v in obj.items() if key.startswith(k) and key.endswith(b)]
      print(name,k,b,[sum(q)//len(q) for q in zip(*x)],flush=True)
