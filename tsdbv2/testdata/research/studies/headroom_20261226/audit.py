from pathlib import Path
import os,sys,tempfile,json,subprocess
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'layout_cost_20261225'))
import run as b
def patch(t):
 p=t/'api.go'
 a=p.read_text()
 def sub(x,y):
    nonlocal a
    assert a.count(x)==1,x
    a=a.replace(x,y)
 sub('base := len(dst)','base := len(dst);M["tiles"]++')
 sub('z.n = len(v)','z.n = len(v);M["segments"]++')
 sub('return append(append(dst[:base]', 'M["direct"]+=float64(len(z.data)-12);return append(append(dst[:base]')
 sub('dst = append(dst, z.data...)','M["step"]+=float64(len(z.data));dst = append(dst, z.data...)')
 sub('state := uint32(low)','before:=len(dst);state := uint32(low)')
 sub('dst = le.AppendUint32(dst, state)','dst = le.AppendUint32(dst, state);record(z,len(dst)-before)')
 sub('dst = append(dst, z.data[12:]...)','M["direct"]+=float64(len(z.data)-12);dst = append(dst, z.data[12:]...)')
 sub('M["direct"]+=float64(len(z.data)-12);return','mark(3,base+1+len(z.data)-12,len(z.data)-12,int(z.mode));M["direct"]+=float64(len(z.data)-12);return')
 sub('M["direct"]+=float64(len(z.data)-12);dst','mark(3,len(dst)+len(z.data)-12,len(z.data)-12,int(z.mode));M["direct"]+=float64(len(z.data)-12);dst')
 sub('M["step"]+=','mark(4,len(dst)+len(z.data),len(z.data),int(z.mode));M["step"]+=')
 sub('record(z,len(dst)-before)','record(z,len(dst)-before);mark(2,len(dst),len(dst)-before,0);mark(5,len(dst)+z.side,z.side,0);mark(1,before,rows[len(rows)-1].low,0)')
 p.write_text(a+'\n'+(h/'stats.go.txt').read_text().split('import "math"')[1])
 subprocess.run(['go','build','-overlay',t/'map.json','-o',t/'probe.exe',h/'probe.go'],check=True)
with tempfile.TemporaryDirectory() as td:
 t=Path(td);b.build(t,'budget');patch(t)
 for name in sys.argv[1:] or ['hourly-strict','building-all','mixed','edge','all-five','buoy','daily-gaps','ghcn-2024-01','hourly-mixed','parking','room-jitter','bdg','field']:
    path=b.edge(t/'e.bin') if name=='edge' else b.mixed(t/'m.bin') if name=='mixed' else json.loads((Path(os.environ['INPUT'])/(name+'.json')).read_text())['path']
    root=t/name
    def go(mode):return json.loads(subprocess.check_output([t/'budget.exe',mode,path,root]))
    go('write');c=go('check')
    inv=b.inventory(root)
    x=json.loads(subprocess.check_output([t/'probe.exe',*root.rglob('*.qvp')]))
    assert c['parts']==c['partitions'] and c['visible']==x['n']
    x.update(panel=name,check=c,files=inv)
    for i,k in enumerate(['bytes','disk']):x[k]=sum(z[i] for f,z in inv.items() if '/wal/' not in f)
    print(name,x['bytes'],x.get('low'),x.get('frameSave'),flush=True)
    out=h/(name+'.json')
    if out.exists():
        old=json.loads(out.read_text())
        for k in old:
            if k not in ('files','disk','check'):assert old[k]==x[k],(k,old[k],x[k])
    out.write_text(json.dumps(x,indent=1))
