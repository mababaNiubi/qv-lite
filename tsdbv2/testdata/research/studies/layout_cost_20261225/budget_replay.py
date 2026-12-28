"""Interleave query-only measurements without rewriting between rounds."""
import itertools,statistics
from run import build, h,s,subprocess,tempfile,Path,json
vs=['v2','fused','budget']
with tempfile.TemporaryDirectory() as td:
    tmp=Path(td)
    for v in vs: build(tmp,v)
    for name in ['hourly-mixed','hourly-strict']:
        path=json.loads((s/'block_values_20261224'/(name+'.json')).read_text(encoding="utf8"))['path']
        def call(v,m):
            return json.loads(subprocess.check_output([tmp/(v+'.exe'),m,path,tmp/(v+name)]))
        for v in vs:
            call(v,'write')
            verify=call(v,'check')
            assert verify['visible']==verify['n'] and verify['parts']==verify['partitions']
        for r,order in enumerate(itertools.permutations(vs)):
            for v in order:
                result=call(v,'query')
                with (h/'budget_replay.jsonl').open('a') as f:print(json.dumps(dict(panel=name,v=v,r=r,query=result)),file=f)

