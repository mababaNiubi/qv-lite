from pathlib import Path
import re,json,collections
h=Path(__file__).parent
cats=['GC','merge','submit','mem','wal','append','compression','QVC','group','flush','publish','other']
lines=['key '+' '.join(cats)+' sampleMS']
for f in sorted(h.glob('*.log')):
 d=collections.Counter()
 for x in re.split(r'-+\+-+\s*',f.read_text())[1:]:
  m=re.match(r'([0-9.]+)(ms|s)\s',x)
  if not m:continue
  v=round(float(m[1])*(1000 if m[2]=='s' else 1))
  for i,pattern in enumerate(['runtime.gc(Bg|Drain|Assist)|runtime.scanObject','mergeLoop|mergeOneStep|mergeRows|partCursor','enqueue|resolveSeries','memtable\\.|/memtable/','/wal\\.|appendWAL|walFloat|floatFrame|finishBlockFrame','ingestBlock|appendBatch','/zstd\\.|compressLoop','/columncodec\\.','/qvp\\.|addMemRows','writeMemtableParts|encodeMemtable','commitMemtable|flushLoop','']):
   if re.search(pattern,x):d[cats[i]]+=v;break
 lines.append(' '.join([f.stem]+[str(d[k]) for k in cats]+[str(sum(d.values()))]))
lines+=['key open feed flush total CPU allocMiB peakMiB parts qvpB totalB diskB walB p99ms windowUS lineUS enqueue ingest append walPublish commit qvp encode manifest merge walBlock']
for f in sorted(h.glob('*.json')):
 w,c,inv=json.loads(f.read_text());v=[w['open'],w['feed'],w.get('flush',-1),w['total'],w['cpu'],w['alloc']/2**20,w['peak']/2**20,w['parts'],sum(x[0] for k,x in inv.items() if k.endswith('qvp')),*[sum(x[i] for k,x in inv.items() if '/wal/' not in k) for i in [0,1]],sum(x[0] for k,x in inv.items() if '/wal/' in k),w['p99']/1e6,c['window'][0],c['line'][0],*w['st'][:9],w['st'][9] if f.stem.endswith('.3') else -1]
 lines.append(f.stem+' '+' '.join(str(round(x,3)) for x in v))
lines.append('real cpu total allocMiB peakMiB parts qvpB totalB diskB walB enqueue ingest append walPublish commit qvp encode manifest merge walBlock')
for f in sorted(h.glob('*.real')):
 w,c,inv=json.loads(f.read_text());v=[w['cpu'],w['seconds'],w['allocated']/2**20,w['peak']/2**20,c['parts'],sum(x[0] for k,x in inv.items() if k.endswith('qvp')),*[sum(x[i] for k,x in inv.items() if '/wal/' not in k) for i in [0,1]],sum(x[0] for k,x in inv.items() if '/wal/' in k),*w['st']]
 lines.append(f.stem+' '+' '.join(str(round(x,4)) for x in v))
s='\n'.join(lines);print(s);(h/'table.txt').write_text(s+'\n')

