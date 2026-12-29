"""Summarize sampled progress. The final T is after Flush and idle merges."""
from pathlib import Path
for path in sorted(Path(__file__).parent.glob('*.txt')):
 lines=path.read_text().splitlines()
 print(path.stem,lines[-1:] or 'empty')
 ticks=[list(map(int,x[2:].replace('{','').replace('}','').split())) for x in lines if x.startswith('T ')]
 if not ticks:continue
 rate={'long':2000000,'mix':1200000,'high':400000,'over':6000000,'noise':2000000}[path.stem]
 if 'PASS' in lines:ticks=ticks[:-1]
 for a in (ticks[:len(ticks)//2],ticks[len(ticks)//2:]):
  if not a:continue
  print('peaks',*[max(c) for c in zip(*a)],'lag',max((i+1)*rate-r[1] for i,r in enumerate(ticks) if r in a))
 for x in lines:
  if x.startswith(('Q ','accepted','drain','closed','S ')):print(x)
  if x.startswith('S '):
   _,length,alloc,wal,n,ms=x.split()
   print('B/pt',int(length)/int(n),'allocated/pt',int(alloc)/int(n),'vs16',16*int(n)/int(length))
 files=[list(map(int,x.split()[2:])) for x in lines if x.startswith('files ')]
 if files:print('disk peaks',*map(max,zip(*files)))
