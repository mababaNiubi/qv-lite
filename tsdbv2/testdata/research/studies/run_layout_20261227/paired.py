"""Interleave queries to distinguish clock/load drift from query regressions."""
from compare import out, here, source, subprocess, tempfile, json, Path

results={}
for name in ('near','room-jitter','bdg'):
    with tempfile.TemporaryDirectory(dir=out) as d:
        path,default=source(d,name)
        def run(version,mode):
            args=[out/(version+'.exe'),mode,path,Path(d)/version]
            return json.loads(subprocess.check_output(args+(['default'] if default else [])))
        entry=results[name]={}
        for version in ('final','base'):
            entry[version]={'write':run(version,'write'),'query':[]}
        for version in ('base','final','final','base','base','final'):
            entry[version]['query'].append(run(version,'query'))
        (here/'paired.json').write_text(json.dumps(results,indent=2))
        print(name,flush=True)
