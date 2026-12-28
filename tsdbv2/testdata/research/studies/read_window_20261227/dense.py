"""One bounded attribution check after conflicting dense ingest results."""
import os,subprocess,tempfile,json,hashlib
from pathlib import Path
here=Path(__file__).resolve().parent
out=Path('bin/audit/read_window_20261227').resolve()
old=out.parent/'resident_flush_20261227'
env=dict(os.environ,GOMAXPROCS='4',CGO_ENABLED='0')
src=old/'probe.go'
# The local overlay restores the P4 reader only. In a P4 checkout build directly.
build=['go','build']
if (out/'base.json').exists():
    build+=['-overlay',out/'base.json']
subprocess.run(build+['-o',out/'p4.exe',src],env=env,check=True)
bins={'A':old/'base.exe','B':out/'p4.exe','C':out/'combo.exe'}
info=[]
for v in 'AABCCBA':
    with tempfile.TemporaryDirectory(dir=out) as d:
        def call(mode):
            return json.loads(subprocess.check_output([bins[v],d,'s1000',mode],env=env))
        call('seed')
        w=call('load')
        info.append(dict(version=v,write=w))
        print(v,w['feed'],w['total'],w['cpu'],w['alloc'],w['parts'],flush=True)
(here/'dense.json').write_text(json.dumps(info,indent=2))
