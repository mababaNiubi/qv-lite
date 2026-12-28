from pathlib import Path
import tempfile,subprocess as sp,sys
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import a
with tempfile.TemporaryDirectory() as tmp:
 e=Path(tmp)/'count.exe'
 sp.run(['go','build','-o',e,h/'main.go'],check=True)
 with (h/'results.txt').open('w') as out:
  print('name N age hrs partitions seals peakRows parts S M P G R minR singleS singleP singleG singleR ptsLT16',file=out,flush=True)
  for n in ('parking','building-all','hourly-strict','bdg','field'):
   sp.run([e,n,a.path(n)],stdout=out,check=True)
