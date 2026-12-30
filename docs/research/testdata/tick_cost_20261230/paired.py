from pathlib import Path
import json,subprocess as sp,os,tempfile
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
c=Path('tsdb/columncodec').resolve()
rep=json.loads((w/'costC.json').read_text())['Replace']
def add(name,s):
 f=w/('paired_'+name)
 f.write_text(s)
 rep[str(c/name)]=str(f)
s=(d/'prior.go.txt').read_text()
s=s[:s.index('// Offsets')]+s[s.index('func (e *Encoder) appendIrregularTicks'):]
s=s.replace('appendIrregularTicks','priorTicks').replace('readTickSet','priorRead')
add('prior.go',s.replace('import (','import ("os"\n')+'''
var version=os.Getenv("PROBE")
func(e *Encoder) selectTicks(dst []byte,p byte,span frameTickRange,v []uint64) []byte{
 switch version{
 case "A":
 if span.high-span.low<=math.MaxUint16{return appendFrameOffsets(dst,p,span,v)}
 e.patches=e.patches[:0];return e.appendTickPrediction(dst,v,p,0,false)
 case "B":return e.priorTicks(dst,p,span,v)
 }
 return e.appendIrregularTicks(dst,p,span,v)
}
''')
for f in ['frame_ticks.go','frame_ticks_merge.go','frame_ticks_decode.go']:
 s=(c/f).read_text().replace('e.appendIrregularTicks','e.selectTicks')
 if f=='frame_ticks_decode.go':s=s.replace('case frameSet:', 'case frameSet: if version=="B"{priorRead(r,dst,lo,hi,q,scale);return}')
 add(f,s)
m=w/'paired.json'
m.write_text(json.dumps(dict(Replace=rep)))
os.environ.update(GOMAXPROCS='4',CGO_ENABLED='0')
exe=w/'paired.exe'
sp.run(['go','build','-overlay',m,'-o',exe,w/'cost.go'],check=True)
for name,order in [('field-20m','ABCACB'),('bdg-2017','CABBAC')]:
 for label in order:
  with tempfile.TemporaryDirectory(dir=w) as td:
   root=Path(td)/'fresh'
   os.environ['PROBE']=label
   obj=json.loads(sp.check_output([exe,'write',w/(name+'.bin'),root]))
   obj.update(name=name,label=label,size=sum(f.stat().st_size for f in root.rglob('*') if f.is_file() and 'wal' not in f.parts))
   print(name,label,obj['seconds'],obj['cpu'],obj['size'],flush=True)
   with (d/'paired.jsonl').open('a') as f:f.write(json.dumps(obj)+'\n')
