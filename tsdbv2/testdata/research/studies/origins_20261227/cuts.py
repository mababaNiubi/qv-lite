from pathlib import Path
h=Path(__file__).parent
out=['|panel|age|h|S|仅分区|仅封表|共同|组边界|Run|单点段|','|---|---|---|---|---|---|---|---|---|---|']
for line in (h/'results.txt').read_text().splitlines()[1:]:
 name,*nums=line.split()
 n,a,d,k,f,peak,parts,s,m,p,g,r,l,x,y,z,w,t=map(int,nums)
 v=[s,g-m,g-p,m+p-s-g,r-g]
 assert min(v)>=0 and sum(v)==r and r>=l and x+y+z+w<=t<=n
 out.append('|'+'|'.join(map(str,[name,a,d,*v,r,x+y+z+w]))+'|')
(h/'cuts.md').write_text('\n'.join(out)+'\n',encoding='utf8')
