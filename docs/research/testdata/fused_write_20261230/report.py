from pathlib import Path
from statistics import mean
d=Path(__file__).resolve().parent
for case in ('walk','wide','merge'):
 for label in 'AB':
  data=[]
  for p in sorted(d.glob(case+'?'+label+'.txt')):
   lines=p.read_text().splitlines()
   assert lines[-1]=='PASS'
   def fields(tag):return [x.split() for x in lines if x.startswith(tag+' ')][-1]
   t=fields('T')
   s=fields('S')
   assert t[2]==s[4] and t[8:10]==['0','0']
   data.append(list(map(int,[fields('accepted')[1],fields('drain')[1],t[3],*t[11:15],*s[1:5]])))
  assert len(data)==2
  print(case,label,*map(mean,zip(*data)))
