"""Compare the corrected pre-P1 executable with the final default reader and writer."""
from pathlib import Path
import sys,os,subprocess,tempfile,json,hashlib
here=Path(__file__).resolve().parent
out=Path('bin/audit/read_window_20261227').resolve()
old=out.parent/'resident_flush_20261227'
src=old/'probe.go'
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0')
subprocess.run(['go','build','-o',out/'combo.exe',src],env=env,check=True)
bins={'A':old/'base.exe','C':out/'combo.exe'}
info={'sha256':{p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (src,*bins.values())}}
reverse='--reverse' in sys.argv
for shape,order in [('s1000','CA'),('s1000000','AC')]:
    if reverse: order=order[::-1]
    for version in order:
        with tempfile.TemporaryDirectory(dir=out) as d:
            def call(v,mode):
                return json.loads(subprocess.check_output([bins[v],d,shape,mode],env=env))
            call(version,'seed')
            w=call(version,'load')
            checks={v:call(v,'read') for v in order}
            assert all(row['parts']==w['parts'] for row in checks.values())
            info[shape+version]={'write':w,'read':checks}
            print(shape,version,w['total'],w['cpu'],w['alloc'],w['peak'],[x['line'][0] for x in checks.values()],flush=True)
(here/('reverse.json' if reverse else 'combined.json')).write_text(json.dumps(info,indent=2))
