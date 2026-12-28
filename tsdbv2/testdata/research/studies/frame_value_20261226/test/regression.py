import os
os.environ['READ_STAGE']='check'
from audit import *
with tempfile.TemporaryDirectory() as td:
 t=Path(td);build(t)
 mp=t/'map.json';o=json.loads(mp.read_text())
 f=t/'cache_research_test.go';f.write_text((here/'cache_test.go.txt').read_text())
 o['Replace'][str(b.c.parent/'engine'/f.name)]=str(f);mp.write_text(json.dumps(o))
 subprocess.run(['go','vet',*t.glob('ib_*.go'),t/'api.go'],check=True)
 import shutil
 tree=t/'source';tree.mkdir()
 for n in ('go.mod','go.sum'):shutil.copyfile(n,tree/n)
 paths=subprocess.check_output(['go','list','-overlay',mp,'-deps','-test','-f','{{if and .Module .Module.Main}}{{.Dir}}{{end}}','./tsdbv2/internal/engine'],text=True)
 for folder in set(paths.splitlines()):
    if not folder:continue
    dest=tree/Path(folder).relative_to(Path.cwd());dest.mkdir(parents=True,exist_ok=True)
    for src in Path(folder).glob('*.go'):shutil.copyfile(src,dest/src.name)
 for name,src in o['Replace'].items():
    dest=tree/Path(name).relative_to(Path.cwd());dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(src,dest)
 subprocess.run(['go','vet','./tsdbv2/internal/engine'],cwd=tree,check=True)
 with (here/'regression.log').open('w') as r:subprocess.run(['go','test','-count=1','-v','-run','TestResearchReadBudget|TestFrameCacheLimitsAndOwnership|TestQueryCacheIsLocalToDatabase','./tsdbv2/internal/engine'],cwd=tree,stdout=r,check=True)
