from measure import *
import measure
def make(t):
 src=[];measure.compileq=lambda t,v,a:src.append(a);build(t,0)
 mp=t/'map.json';overlay=json.loads(mp.read_text())
 root=b.c.parent
 def put(folder,name,a):
    p=t/name;p.write_text(a,encoding='utf8');overlay['Replace'][str(root/folder/name)]=str(p)
 def read(folder,name):return (root/folder/name).read_text(encoding='utf8')
 put('qvp','detach.go',(h/'detach.go.txt').read_text())
 put('qvp','frame.go',read('qvp','frame.go').replace('case PlainFrame:', '''case 2:
 var err error
 raw,err=rejoin(payload,scratch,int(rawLen),decoder)
 if err!=nil{return nil,err}
 case PlainFrame:'''))
 w=read('engine','part_writer.go').replace('.store.compress(','.store.bodyCompress(')
 w=w.replace('codec := pw.store.frameCodec()', '''codec:=pw.store.frameCodec()
 if codec==qvp.ZstdFrame&&len(comp)>0&&comp[0]==0{codec=2;comp=comp[1:]}''')
 put('engine','part_writer.go',w)
 a=read('engine','part_compression.go').replace('job.writer.store.compress(','job.writer.store.bodyCompress(')
 body=a[a.index('func (s *partStore) compress('):].replace(' compress(', ' bodyCompress(').replace('dst = enc.EncodeAll(src, dst)','if directEnabled{dst=qvp.Detach(src,dst,enc)}else{dst=enc.EncodeAll(src,dst)}')
 put('engine','part_compression.go',a+'\n'+body)
 put('engine','part_frame.go',(t/'part_frame.go').read_text(encoding='utf8').replace('b.comp[12]==qvp.ZstdFrame','b.comp[12]!=qvp.PlainFrame'))
 mp.write_text(json.dumps(overlay));compileq(t,'base',src[0])
 go('go','build','-overlay',mp,'-o',t/'check.exe',h/'validate.go')
if __name__=='__main__':
 with tempfile.TemporaryDirectory() as td:
    t=Path(td);make(t)
    for n in sys.argv[1:]:
        for di in ([1,0] if n in ['bdg','building-all'] else [0,1]):
            os.environ['DIRECT']=str(di);db=t/(n+str(di))
            def job(k):return json.loads(subprocess.check_output([t/'base.exe',k,path(n),db]))
            w=job('write');check=job('check')
            assert check['visible']==w['n'] and check['parts']==check['partitions']
            inv=b.inventory(db)
            a=json.loads(subprocess.check_output([t/'check.exe',*db.rglob('*.qvp')]))
            for i,k in enumerate(['size','disk']):a[k]=sum(z[i] for f,z in inv.items() if '/wal/' not in f)
            print(n,di,a,w['seconds'],flush=True)
            with (h/'mixdb.jsonl').open('a') as f:print(json.dumps(dict(n=n,di=di,w=w,check=check,files=inv,**a)),file=f)
        for rep in range(2):
            for di in ([0,1] if not rep else [1,0]):
                db=t/(n+str(di));x=job('query')
                with (h/'mixreads.jsonl').open('a') as f:print(json.dumps(dict(panel=n,di=di,rep=rep,**x)),file=f)
