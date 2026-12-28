from pathlib import Path
import tempfile,sys,subprocess as sp,json
h=Path(__file__).resolve().parent
sys.path.insert(0,str(h.parent/'three_way_20261226'))
from bench import a,b,q
root=b.c.parent
with tempfile.TemporaryDirectory() as td:
 t=Path(td);mp={}
 def edit(name,changes):
  f=root/(name+'.go');s=f.read_text(encoding='utf8')
  if 'import (' not in s:s=s.replace('package engine','package engine\nimport (\n)')
  for old,new in changes:
   assert old in s,(name,old)
   s=s.replace(old,new,1)
  g=t/f.name;g.write_text(s,encoding='utf8');mp[str(f)]=str(g)
 def wrap(name,obj,i):
  old=obj+'.Sync()';edit(name,imp+[(old,'probe.Measure('+str(i)+','+obj+'.Sync)')])
 imp=[('import (','import (probe "github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk";')]
 edit('disk/directory',[('import (','import ("time";"sync/atomic";'),('func SyncDir','''var N,T [18]atomic.Int64
func Start(i int)func(){s:=time.Now();return func(){T[i].Add(time.Since(s).Nanoseconds());N[i].Add(1)}}
func Measure(i int,f func()error)error{defer Start(i)();return f()}
func Stats()[18][2]int64{var v [18][2]int64;for i:=range v{v[i]=[2]int64{N[i].Load(),T[i].Load()}};return v}
func SyncDir''')])
 wrap('engine/series_catalog','c.f',0)
 wrap('engine/manifest','m.f',1)
 wrap('qvp/archive/store','fd',2)
 wrap('qvp/archive/direct_writer','w.f',3)
 edit('wal/wal_sync_windows',imp+[('writer.Sync()','probe.Measure(4,writer.Sync)'),('f.Sync()','probe.Measure(4,f.Sync)')])
 wrap('wal/wal_sync','f',5)
 edit('wal/shared_wal_recovery',imp+[('err = f.Sync()','err = probe.Measure(6,f.Sync)'),('err = f.Sync()','err = probe.Measure(7,f.Sync)')])
 def timed(k,i):return k,k+';defer probe.Start('+str(i)+')();'
 edit('engine/table_commit',imp+[timed('commitMemtable(m *tableBuffer, retireWAL bool) ([]uint64, error) {',8),timed('publishFlush(m *tableBuffer, parts []*part) ([]*part, error) {',9)])
 edit('engine/table_flush_rows',imp+[timed('writeMemtableParts(m *tableBuffer) ([]*part, error) {',10),timed('encodeMemtable(m *tableBuffer, pool *compressPool) ([]*partWriter, error) {',11)])
 edit('wal/shared_wal',imp+[timed('SyncThrough(required uint64) error {',12),timed('Checkpoint(table uint32, through uint64) error {',13)])
 edit('engine/table_merge',imp+[timed('selected = slices.Clone(selected)',14)])
 edit('engine/part_merge_rows',imp+[('active = append(active, p)','probe.N[15].Add(int64(p.rows));active = append(active,p)')])
 edit('engine/part_writer',imp+[('pw.g.AddRawValues','probe.N[16].Add(int64(len(ts)));pw.g.AddRawValues')])
 edit('qvp/archive/image',imp+[timed('appendTo(f *os.File, off int64) error {',17)])
 (t/'m.json').write_text(json.dumps({'Replace':mp}))
 main=q.replace('"io"','"io";"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"').replace('31 * 24 * time.Hour, MaxParts: 1, MemtableBytes: 128 << 20, FlushInterval: -1, Sync: db.Synced','time.Hour').replace('4096','1474')
 main=main.replace('f, e := os.Open(path)','''key:=os.Args[4];if key[1]=='d'{opts.PartitionInterval=24*time.Hour}
 if mode=="check"{opts.FrameCacheBytes=32<<20}
 var wait,syn []int64
 f, e := os.Open(path)''')
 main=main.replace('ck(d.CreateFloatTable("m", 0))','ck(d.CreateFloatTable("m", 0));m["base"]=disk.Stats();start=ticks()')
 main=main.replace('ck(d.WriteFloatBatch("m", pts[:x]))','''assert(pts[0].Timestamp==pts[x-1].Timestamp);ck(d.WriteFloatBatch("m", pts[:x]))
 if key[0]=='S'{u:=time.Now();ck(d.Sync());syn=append(syn,time.Since(u).Nanoseconds())}
 if key[0]=='F'||(i+x)%(24*1474)==0{u:=time.Now();ck(d.Flush("m"));wait=append(wait,time.Since(u).Nanoseconds())}''')
 main=main.replace('ck(d.Flush("m"))\n\t\tck(d.Sync())','''m["end"]=disk.Stats();m["wait"]=wait;m["syn"]=syn;ck(d.Flush("m"));ck(d.Sync());m["empty"]=disk.Stats()''')
 main=main.replace('m["seconds"] =','m["after"]=disk.Stats();m["seconds"] =')
 main=main.replace('total := 0','if mode=="sample"{var ns []int64;for j:=0;j<16;j++{s:=time.Now();v,er:=d.QueryFloat("m",tags[j*89],0,math.MaxInt64);ck(er);assert(len(v)==168);ns=append(ns,time.Since(s).Nanoseconds())};m["lat"]=ns;ck(d.Close());emit();return};total := 0')
 f=h/'temp.go';f.write_text(main)
 try:sp.run(['go','build','-overlay',t/'m.json','-o',t/'test.exe',f],check=True)
 finally:f.unlink()

 f=h/'temp.go'
 tc=t/'table_commit.go';src=tc.read_text(encoding='utf8')
 assert src.count('tbl.owner.journal.syncThrough(m.maxSeq)')==1
 src=src.replace('tbl.owner.journal.syncThrough(m.maxSeq)','walResult').replace('parts, err := tbl.writeMemtableParts(m)', '''var barrier chan error
 if retireWAL{barrier=make(chan error,1);go func(){barrier<-tbl.owner.journal.syncThrough(m.maxSeq)}()}
 parts, err := tbl.writeMemtableParts(m)
 var walResult error
 if retireWAL{walResult=<-barrier}''')
 tc.write_text(src,encoding='utf8')
 f.write_text(main)
 try:sp.run(['go','build','-overlay',t/'m.json','-o',t/'overlap.exe',f],check=True)
 finally:f.unlink()
 for key in sys.argv[1:]:
  d=t/key;exe=t/('overlap.exe' if 'x' in key else 'test.exe')
  def call(mode):return json.loads(sp.check_output([exe,mode,a.path('hourly-strict'),d,key]))
  w=call('write');print(key,w['feed'],flush=True);c=call('check');assert c['visible']==247632
  if len(key)>2:c['lat']=call('sample')['lat']
  (h/(key+'.json')).write_text(json.dumps([w,c,b.inventory(d)]))


 if 'Fhx1' in sys.argv:
  with (h/'recovery.log').open('wb') as out:
   sp.run(['go','test','-overlay',t/'m.json','-count=1','-v','-run','^Test(CrashAtEveryCommitStep|SeriesSyncFailureKeepsCheckpoint|SharedWALConcurrentTableWorkers|WALSyncRacesCheckpointRetirement|WALRotationAfterCoveredFlush|ExpireDuringFlush|WriteFlushReadBack|SharedCheckpointProtectsCatalogPrefix|IngestCrashKeepsBatchesWhole|CoveredWALSmallCheckpoint)$','./tsdbv2/internal/engine'],check=True,stdout=out,stderr=sp.STDOUT)
