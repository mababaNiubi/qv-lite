from pathlib import Path
import json,subprocess as sp,os
d=Path(__file__).resolve().parent
c=Path('tsdb/columncodec').resolve()
w=Path('_audit/codec30').resolve()
rep={}
def add(name,s):
 f=w/('micro_'+name)
 f.write_text(s)
 rep[str(c/name)]=str(f)
s=(d/'prior.go.txt').read_text()
s=s[:s.index('// Offsets')]+s[s.index('func (e *Encoder) appendIrregularTicks'):]
s=s.replace('appendIrregularTicks','priorTicks').replace('readTickSet','priorRead')
add('prior.go',s+'\nvar version byte\n')
f='frame_ticks.go'
s=(c/f).read_text().replace('out := e.appendIrregularTicks(dst, places, span, values)','''if version=='A' {
 if span.high-span.low<=math.MaxUint16{return appendFrameOffsets(dst,places,span,values),true}
 e.patches=e.patches[:0];return keepOrRaw(dst,e.appendTickPrediction(dst,values,places,0,false),words),true
 }
 if version=='B'{return keepOrRaw(dst,e.priorTicks(dst,places,span,values),words),true}
 out:=e.appendIrregularTicks(dst,places,span,values)''')
add(f,s)
f='frame_ticks_decode.go'
add(f,(c/f).read_text().replace('case frameSet:',"case frameSet: if version=='B'{priorRead(r,dst,lo,hi,q,scale);return}"))
s=(c/'tick_set.go').read_text()
s=s.replace('plan.bytes = math.MaxInt','plan.bytes = math.MaxInt; candidates++').replace('// An inconclusive','trials++; // An inconclusive')
add('tick_set.go',s+'\nvar candidates,trials int\n')
add('micro_test.go',(d/('cycles.go.txt' if 'cycles' in __import__('sys').argv else 'micro.go.txt')).read_text())
m=w/'micro.json'
m.write_text(json.dumps(dict(Replace=rep)))
os.environ.update(GOMAXPROCS='1',CGO_ENABLED='0',PAN=str(w))
sp.run(['go','test','-overlay',m,'./tsdb/columncodec','-run','^TestPanelCPU$','-count=1','-v'],check=True)
