"""From repository root: build base before changing P1, build new after, then run."""
import json, os, subprocess as sp, sys, tempfile
from pathlib import Path
h = Path(__file__).resolve().parent
out = Path('bin/audit/resident_flush_20261227').resolve()
out.mkdir(parents=True, exist_ok=True)
os.environ['GOMAXPROCS'] = '4'
os.environ['CGO_ENABLED'] = '0'
if sys.argv[1] == 'build':
    sys.path.insert(0, str(h.parent/'three_way_20261226'))
    from bench import q
    prefix = q[:q.index('func main')].replace('"io"', '"strconv"').replace('"encoding/binary"', '')
    body = (h.parent/'cardinality_20261226'/'body.txt').read_text()
    body = body[:body.index('m["first"]')]+'emit();_=fmt.Sprint\n}'
    body = body.replace('time.Sleep(time.Until(start.Add(time.Duration(i/2000)*10*time.Millisecond)))','')
    body = body.replace('float64(engine.First.Load())','0').replace('var ms runtime', '_,e=d.PartCount("m");ck(e);var ms runtime')
    body = body.replace('m["parts"]=p;', 'if k==1000000{for p>7&&time.Since(start)<60*time.Second{time.Sleep(time.Millisecond);p,e=d.PartCount("m");ck(e)};assert(p==7)};m["parts"]=p;')
    f = out/'probe.go'
    f.write_text(prefix+body,encoding='utf8')
    sp.run(['go','build','-o',out/(sys.argv[2]+'.exe'),f],check=True)
else:
    for key in sys.argv[2:]:
        v, arg, n = key.split('.')
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            def run(mode):
                return json.loads(sp.check_output([out/(v+'.exe'),tmp,arg,mode]))
            run('seed')
            w = run('load')
            c = run('read')
            assert w['parts'] == c['parts']
            data = dict(write=w, read=c)
            (h/(key+'.json')).write_text(json.dumps(data))
            print(key, w['parts'], w['total'], w['cpu'], w['alloc'], w['peak'], c['line'][0], flush=True)
