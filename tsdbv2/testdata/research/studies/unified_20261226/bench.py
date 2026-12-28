from pathlib import Path
import sys,tempfile,subprocess,os,json
here=Path(__file__).resolve().parent
base=here.parent/'layout_cost_20261225'
sys.path.insert(0,str(base))
import run as driver
def source(f):
    a=(here/f).read_text(encoding='utf-8-sig')
    if os.getenv('ROUNDSET')=='1' and f=='uni.go.txt':
        a=(here/'round.go.txt').read_text(encoding='utf8')
    return a
def build(t):
    driver.build(t,'budget')
    overlay=t/'map.json'
    rep=json.loads(overlay.read_text())['Replace']
    c=driver.c
    def put(root,n,a):
        (t/n).write_text(a,encoding='utf8')
        rep[str(root/n)]=str(t/n)
    put(c/'ib','universe.go',source('uni.go.txt'))
    if 'test' in sys.argv:
        (t/'universe_test.go').write_text(source('test.go.txt'))
        subprocess.run(['go','test','-v',*t.glob('ib_*.go'),t/'api.go',t/'universe.go',t/'universe_test.go'],check=True)
        return
    install(t,put,rep)
    if os.getenv('ROUNDSET')=='1':
        for file in ['numbers.go','dense_decode.go','range_ib.go']:
            path=t/file
            path.write_text(path.read_text(encoding='utf8').replace('242','243'),encoding='utf8')
    overlay.write_text(json.dumps(dict(Replace=rep)))
    subprocess.run(['go','build','-overlay',overlay,'-o',t/'uni.exe',base/'main.go'],check=True)
def install(t,put,rep):
    c=driver.c
    load=lambda name:(t/name).read_text(encoding='utf8')
    a=load('codec.go')
    assert 'batch *ib.Encoder' in a
    a=a.replace('*ib.Encoder','*ib.Universe').replace('new(ib.Encoder)','new(ib.Universe)').replace('1024,nil','256,nil').replace('i+=1024','i+=256').replace('i+1024','i+256')
    a=a[:a.index('func readIB(')]+'''
func readIB(r *reader,dst []uint64){
 if len(r.data)<2{r.bad=true;return}
 size:=int(r.data[0])+256*int(r.data[1]&15)
 if size<4||size-1>len(r.data)||!ib.URead(r.take(size-1),dst){r.bad=true}
}
'''
    put(c,'codec.go',a)
    put(c,'numbers.go',(c/'numbers.go').read_text(encoding='utf8').replace('tag := mode(r.byte())','tag := mode(r.byte());if tag==242&&kind==Float64{readIB(r,dst);return}',1))
    put(c,'dense_decode.go',(c/'dense_decode.go').read_text(encoding='utf8').replace('> frameTicks {','> frameTicks && !(kind==Float64 && r.data[0]==242) {'))
    put(c,'range_ib.go',source('range.go.txt'))
def run(t):
    os.environ['OUTPUT']=str(here/os.getenv('TARGET','full.jsonl'))
    for r in range(int(os.getenv('ROUNDS','1'))):
        for name in sys.argv[1:]:
            if name in ['mixed','edge']:
                path=getattr(driver,name)(t/'generated.bin')
            else:path=json.loads((here.parent/'block_values_20261224'/(name+'.json')).read_text(encoding='utf8'))['path']
            for v in (['uni'] if os.getenv('SIZE_ONLY')=='1' else (['budget','uni'] if r%2==0 else ['uni','budget'])):
                driver.run(t,name,path,v,r)

if __name__=='__main__':
    with tempfile.TemporaryDirectory() as root:
        t=Path(root)
        build(t)
        if 'test' not in sys.argv:run(t)


