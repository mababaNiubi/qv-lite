from pathlib import Path
import json,sys
d=Path(__file__).resolve().parent
root=d.parents[4]
v=root/'tsdbv2/internal'
a=root/'bin/audit'/d.name
a.mkdir(exist_ok=True,parents=True)
def cut(s,start,end,new):
 i=s.index(start);return s[:i]+new+s[s.index(end,i):]
def old(m):
 t=m['table']
 t=cut(t,'type Buffer struct','m              *Table','type Buffer struct {id,block uint32;s *Series;')
 t=t.replace('*multiRows','*Buffer').replace('if len(b.wrows) >= SmallRows','if len(b.wrows)==1 {b.wrows=b.m.promote(b.wrows[0])} else if len(b.wrows) >= SmallRows')
 t=cut(t,'func (m *Table) appendValue','n := len(b.wrows)\n','func (b *Buffer) publish(){\n')
 t=cut(t,'spareMulti','promoted','')
 t=t.replace('cached.multi.m','cached.m').replace('m.mu.Lock()\n\t\tb = m.bufs.alloc(m, s)','b=m.bufs.alloc(m,s);m.mu.Lock()').replace('m.bufs.add(b)','m.bufs.add(b)')
 t=cut(t,'} else if cache && b.multi','return b\n','};if cache{s.cur.Store(b)};')
 t=t.replace('if b.multi != nil {','{').replace('m.appendValue(b, Row{ts, word})','b.appendValue(Row{ts,word})')
 t=cut(t,'promoting :=','if b.block','b.appendValue(r);')
 t=cut(t,'func (slot *Buffer) View','if b.unordered','func (b *Buffer) View()([]Row,[]int32,bool,bool){')
 t=t.replace('b.m.bufs.dense +','len(b.m.bufs.dense) +').replace('b.m.bufs.dense+','len(b.m.bufs.dense)+').replace('return m.bufs.dense +','return len(m.bufs.dense) +')
 t=t.replace('func(func(*Buffer) bool) { return m.bufs.sorted }','[]*Buffer {return m.bufs.sorted()}')
 m['table']=t
 s=m['index'].replace('"math/bits"','')
 s=cut(s,'dense ','pages ','dense []*Buffer\n')
 s=cut(s,'seeds ', 'func (x *memSeries) get','}\n')
 s=s.replace('uint64(x.dense)','uint64(len(x.dense))').replace('x.at(int(offset))','x.dense[offset]').replace('.s.ID','.id')
 s=cut(s,'// at ','func (x *memSeries) add','')
 s=s.replace('x.dense == 0','len(x.dense)==0').replace('x.pagedSeries == 0 && ','').replace('x.dense++','if b.m.writeChunkSlots>0{x.dense=appendBudgeted(x.dense,b)}else{x.dense=append(x.dense,b)}')
 s=cut(s,'// sorted','// buffers','''func (x *memSeries) sorted() []*Buffer{
 if x.pagedSeries==0{return x.dense}
 out:=make([]*Buffer,0,len(x.dense)+x.pagedSeries)
 if !x.unorderedIDs{for b:=range x.buffers{out=append(out,b)};return out}
 keys:=make([]uint32,0,len(x.pages));for k:=range x.pages{keys=append(keys,k)};slices.Sort(keys)
 dense:=x.dense
 add:=func(b *Buffer){if len(dense)>0&&b.id>x.base{out=append(out,dense...);dense=nil};out=append(out,b)}
 for _,k:=range keys{p:=x.pages[k];if p.slots==nil{add(p.single);continue};for _,b:=range p.slots{if b!=nil{add(b)}}}
 return append(out,dense...)}
 type seriesSlot struct{buf Buffer;seed [1]Row}
 ''')
 s=s.replace('[]Buffer','[]seriesSlot').replace('&slots[j])','&slots[j].buf)')
 s=cut(s,'if x.chunkSize == 0','x.spare = make','n:=min(len(x.dense)+x.pagedSeries+1,ChunkSlots);if m.writeChunkSlots>0{n=min(n,m.writeChunkSlots)};')
 s=cut(s,'x.seeds = make','m.slotCapacity','')
 s=cut(s,'*slot = Buffer','// promote','slot.buf=Buffer{id:s.ID,s:s,m:m,wrows:slot.seed[:0]};return &slot.buf}\n')
 s=cut(s,'m.spareMulti = make','m.spareRows = make','')
 s=s[:s.index('b := &m.spareMulti')]+'return rows}\n'
 m['index']=s.replace('promote(first Row) *multiRows','promote(first Row) []Row')
 s=m['budget'].replace('unsafe.Sizeof(Buffer{}) + unsafe.Sizeof(Row{})','unsafe.Sizeof(seriesSlot{})').replace(' + unsafe.Sizeof(multiRows{})','').replace('[]Buffer(nil)','[]seriesSlot(nil)').replace('charge := m.writeAlloc +','charge:=m.writeAlloc+int64(len(m.bufs.dense))*4*int64(unsafe.Sizeof((*Buffer)(nil)))+').replace('cap(m.pubTouched))*int64','cap(m.pubTouched))*int64')
 s=s.replace('int64(cap(m.pubTouched))*int64','int64(cap(m.bufs.dense)+cap(m.pubTouched))*int64')
 m['budget']=s
for label in ('A','B','M'):
 files={}
 def save(pkg,name,s):
  p=a/(label+name+'.go')
  p.write_text(s,encoding='utf8')
  files[str(v/pkg/(name+'.go'))]=str(p)
 if label=='A':
  m={n:(v/'memtable'/(n+'.go')).read_text(encoding='utf8') for n in ('table','index','budget')}
  old(m)
  for n,s in m.items():save('memtable',n,s)
 for n in ('table_flush_rows','table_write','table_flush','part_writer','part_merge_rows','table_merge','table_query','part_frame'):
  s=(v/'engine'/(n+'.go')).read_text(encoding='utf8')
  if label=='A':s=s.replace('for series := range m.Series()', 'for _,series := range m.Series()')
  if label!='B':
   s=s.replace('m.sealCharge(tbl.activeCapacity.Load()) >=','m.Bytes >=').replace('if charged >=','if m.Bytes >=').replace('.AddStoredWords(','.AddWords(')
  if (d/'probe.go').exists():
   s=s.replace('if err := tbl.waitPublication(); err != nil {','q0:=monotonicNanos();qerr:=tbl.waitPublication();studyWait=monotonicNanos()-q0;if err:=qerr;err!=nil{').replace('b.raw = raw[:0:cap(raw)]','if b.cache!=nil{studyRaw+=int64(len(raw));studyDisk+=int64(n)};b.raw=raw[:0:cap(raw)]')
   s=s.replace('merged, written, err := tbl.mergePartsWithOptions','m0:=monotonicNanos();merged, written, err := tbl.mergePartsWithOptions').replace('merged.seq = mergedSeq','studyMerge+=monotonicNanos()-m0;studyRows+=int64(merged.rows);merged.seq=mergedSeq').replace('if err := pw.g.AddRawValues','studyCopy+=int64(len(ts));if err := pw.g.AddRawValues').replace('ts, val := buf.TS[:n], buf.val[:n]','studyRuns++;if n==1{studySingle++};ts,val:=buf.TS[:n],buf.val[:n]')
  save('engine',n,s)
 if (d/'probe.go').exists():files[str(v/'engine/joint_test.go')]=str(d/'probe.go')
 (a/(label+'.json')).write_text(json.dumps({'Replace':files}))
