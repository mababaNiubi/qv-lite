from pathlib import Path
import re,collections,gzip
d=Path(__file__).parent
for sh in ['mixed','parallel']:
 s=gzip.open(d/'raw'/(sh+'.log.gz'),'rt',encoding='utf8').read()
 g=re.search(r'G=(\d+) Log .*Message="writer"',s)[1]
 rows=list(re.finditer(r'StateTransition Time=(\d+) GoID='+g+r' \w+->(\w+) Reason="([^"]*)"',s))
 t=collections.Counter()
 for a,b in zip(rows,rows[1:]):
  if a[2]!='Waiting':continue
  stack=s[a.end():a.end()+2300].split('\n\n')[0]
  frame=re.findall(r'/(\w+\.go:\d+)',stack)
  t[a[3]+' '+' '.join(frame[-3:])]+=int(b[1])-int(a[1])
 print(sh,[(k,round(v/1e6,2)) for k,v in t.most_common(8)])
