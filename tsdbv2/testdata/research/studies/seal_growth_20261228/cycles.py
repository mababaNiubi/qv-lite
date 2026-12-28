# Same counters on both sides; isolate pre-seal and refund over two merge cycles.
exec(__import__("pathlib").Path(__file__).with_name("build.py").read_text())
src=probe.read_text(encoding="utf8").replace("1000, 18000", "1000, 36000")
p=a/'cycles.go'
p.write_text(src,encoding="utf8")
files[str(v/'engine/joint_test.go')]=str(p)
for name in ['enabled','control']:
 if name=='control':
  for file,begin,end in [('table_write','if hint := m.GrowthHint()', 'm.BeginBlock()'),('table_flush','if tbl.write.budget != nil {\n\t\ttbl.returnWriteBuffer(m.SealBudget())','m.sealedAt =')]:
   path=v/'engine'/(file+'.go')
   s=path.read_text(encoding='utf8')
   i=s.index(begin)
   p=a/('off'+file+'.go')
   p.write_text(s[:i]+s[s.index(end,i):],encoding='utf8')
   files[str(path)]=str(p)
 (a/(name+'.json')).write_text(json.dumps({'Replace':files}))
if '--inventory' in __import__('sys').argv:
 p=a/'cycles.go'
 p.write_text(src.replace('studyDisk, studyRaw = 0, 0','''snap:=db.acquire()
 for _,part:=range snap.parts {fmt.Println("PART",part.rows,part.size,filepath.Base(part.path))}
 db.release(snap)
 studyDisk, studyRaw = 0, 0''').replace('length += info.Size()','if filepath.Ext(path)==".qvp"{fmt.Println("ARCHIVE",filepath.Base(path),info.Size())};length += info.Size()'),encoding='utf8')

