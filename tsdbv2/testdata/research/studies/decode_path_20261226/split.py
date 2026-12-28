from profile_reads import *
def make(t):
 p=t/'api.go';a=p.read_text()
 a=a.replace('state := uint32(low)','''nbits:=0;for _,w:=range z.widths[:z.n]{nbits+=max(0,int(w)-1)}
 atLow:=Start+len(dst)
 Spans=append(Spans,[3]int{atLow-(nbits+7)/8,atLow,1})
 state := uint32(low)''').replace('dst = le.AppendUint32(dst, state)','dst = le.AppendUint32(dst, state);Spans=append(Spans,[3]int{atLow,Start+len(dst),2})')
 assert a.count('Spans=')==2
 p.write_text(a+'\nvar M=map[string]float64{};var Start int;var Spans [][3]int')
 s=(h.parent/'headroom_20261226'/'probe.go').read_text()
 s=s[:s.index('for i := range ib.Masks')]+'''orig:=raw;ib.Spans=ib.Spans[:0]
 '''+s[s.index('pos += n'):]
 s=s.replace('len(ib.Masks[0])','len(orig)').replace('clear(ib.Masks[0][ib.Start : ib.Start+h[5]])','').replace('ib.Fold = int(r.SID & 1)','')
 s=s[:s.index('for i, k := range []string')]+'''
 for i,k:=range []string{"low","ans","both"}{detached(orig,enc,dec,i+1,len(payload),k)}
 }
 if pos!=end{panic("end")}
 }
 ck(json.NewEncoder(os.Stdout).Encode(m))
 }
 '''
 x=h/'probe_tmp.go';y=h/'split_tmp.go'
 try:
    x.write_text(s);y.write_text((h/'split.go.txt').read_text())
    go('go','build','-overlay',t/'map.json','-o',t/'split.exe',x,y)
 finally:x.unlink();y.unlink()
if __name__=='__main__':
 t=Path(sys.argv[1]);make(t)
 for name in sys.argv[2:]:
    x=json.loads(subprocess.check_output([t/'split.exe',*(t/(name+'0')).rglob('*.qvp')]))
    print(name,x,flush=True)
    (h/(name+'.split.json')).write_text(json.dumps(x,indent=2))
