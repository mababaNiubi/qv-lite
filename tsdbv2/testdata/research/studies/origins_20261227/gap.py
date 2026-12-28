from pathlib import Path
import tempfile,subprocess as sp,sys
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import a
with tempfile.TemporaryDirectory() as tmp:
 src=Path(tmp)/'gap.go';src.write_text((h/'gap.go.txt').read_text())
 e=Path(tmp)/'count.exe'
 sp.run(['go','build','-o',e,src],check=True)
 with (h/'gaps.txt').open('w') as out:
  print('name minNS lt120 lt150 lt3600 back timestampBatches',file=out,flush=True)
  for n in ('parking','building-all','hourly-strict','bdg','field'):
   sp.run([e,n,a.path(n)],stdout=out,check=True)
