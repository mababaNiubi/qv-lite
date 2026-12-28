from pathlib import Path
h=Path(__file__).parent;m=h/'locality';m.mkdir(exist_ok=True)
s=(h/'tier/run.py').read_text()
s=s[:s.index(" f=")] + s[s.index(" f="):] if " f=" in s else s
i=s.index(";f=b.c.parent")
s=s[:i]+""";f=b.c.parent/'engine'/'part_frame.go'
 g=f.read_text(encoding='utf8').replace('package engine','package engine\\nimport at2 "sync/atomic"',1).replace('return raw, nil','Hit.Add(1);return raw, nil',1).replace('raw, err := qvp.DecodeFrame','IO.Add(int64(n));Miss.Add(1);raw, err := qvp.DecodeFrame')+'\\nvar IO,Hit,Miss at2.Int64\\n'
"""+s[s.index(" (t/f.name)"):]
(m/'run.py').write_text(s)
s=(h/'body.txt').read_text().replace('"again","line"','"again","line","near","hot","hot2"').replace('for _,s:=range slots{','engine.IO.Store(0);engine.Hit.Store(0);engine.Miss.Store(0);for j,s:=range slots{if key=="near"{s=j};if key=="hot"||key=="hot2"{s=slots[j%8]};').replace('float64(points)}}','float64(points),float64(engine.IO.Load()),float64(engine.Miss.Load()),float64(engine.Hit.Load())}}')
(m/'body.txt').write_text(s)
