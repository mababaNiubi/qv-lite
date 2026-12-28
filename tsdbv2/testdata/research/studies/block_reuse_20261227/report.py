import json,pathlib
for f in sorted(pathlib.Path(__file__).parent.glob('*.json')):
 d=json.loads(f.read_text());w=d['write'];files=d['files'];print(f.stem,round(w['mergeMS']),w['mix'],w['raw'],w['stat'][1][:8],sum(v[0] for k,v in files.items() if k.endswith('.qvp')),*[sum(v[i] for k,v in files.items() if '/wal/' not in k) for i in (0,1)])
