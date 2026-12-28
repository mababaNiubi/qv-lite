import json,pathlib,statistics as st
h=pathlib.Path(__file__).parent
rows=[]
for f in sorted(h.glob('*.json')):
 w,c,inv=json.loads(f.read_text());ns=[(x[0]-y[0],round((x[1]-y[1])/1e6,2)) for x,y in zip(w['end'],w['base'])]
 def times(k):
  a=sorted(w[k] or []);return [round(t/1e6,2) for t in [st.median(a),a[int(len(a)*.95)],sum(a)]] if a else []
 files=[k for k in inv if k.endswith('.qvp')]
 rows.append(' '.join(map(str,[f.stem,round(w['feed'],3),c['parts'],len(files),*[sum(v[i] for k,v in inv.items() if '/wal/' not in k) for i in [0,1]],sum(v[0] for k,v in inv.items() if '/wal/' in k),times('wait'),times('syn'),*[str(a)+'/'+str(b) for a,b in ns],sum(a[0]-b[0] for a,b in zip(w['empty'][:8],w['end'][:8]))])))
s='key seconds parts qvp filesB allocB walB flushMS syncMS series man data mergeFile wal closed headSeg head commit publish qvp encode syncThrough checkpoint merge mergeRows passRows append extraSync\n'+'\n'.join(rows)
print(s);(h/'table.txt').write_text(s+'\n')

