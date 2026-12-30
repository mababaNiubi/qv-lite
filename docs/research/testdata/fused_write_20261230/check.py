from pathlib import Path
import os,subprocess as sp,json
d=Path(__file__).resolve().parent
w=Path('_audit/codec30').resolve()
c=Path('tsdb/columncodec').resolve()
def old(f):return sp.check_output(['git','show','e5882b7:tsdb/columncodec/'+f]).decode()
s=old('frame_ticks.go')
body=s[s.index('func (e *Encoder) appendFrameTicks('):s.index('func appendFrameSteps')]
s=old('frame_scale.go')
body+=s[s.index('func fillFrameTicks'):]
s=old('tick_set.go')
body+=s[s.index('func predictionFloor'):s.index('// Read only requested')]
for name in ['appendFrameTicks','fillFrameTicks','appendIrregularTicks']:
 body=body.replace(name,name+'Old')
s=(c/'frame_ticks.go').read_text().replace('import (','import ("math/bits"\n').replace(' // appendWords has',' // appendWords has').replace('// appendWords has',"if version=='B'{return e.appendFrameTicksOld(dst,words,places)}; // appendWords has")
(w/'ab.go').write_text(s+'\nvar version byte\n'+body)
t=(d.parent/'tick_cost_20261230/cycles.go.txt').read_text()
t=t.replace('candidates,trials=0,0;','').replace('fmt.Println("candidates trials",candidates,trials);','').replace('range 3{','range 1{').replace('"ABC"','"BC"').replace(',"CBA","CAB","BAC","BCA","ACB"',',"CB","BC","CB","BC","CB"')
(w/'abtest.go').write_text(t)
m=w/'ab.json'
m.write_text(json.dumps(dict(Replace={str(c/'frame_ticks.go'):str(w/'ab.go'),str(c/'ab_test.go'):str(w/'abtest.go')})))
sp.run(['go','test','-overlay',m,'./tsdb/columncodec','-run','^TestPanelCPU$','-count=1','-v'],env=dict(os.environ,PAN=str(w),CGO_ENABLED='0',GOMAXPROCS='1'),check=True)
