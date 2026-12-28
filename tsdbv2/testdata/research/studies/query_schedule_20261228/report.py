from pathlib import Path
root=Path(__file__).parent
for name in ["old3","next3","next4","old4"]:
 p=root/"raw"/(name+".txt")
 if not p.exists(): continue
 data=["-"]*6
 for line in p.read_text(encoding="utf8").splitlines():
  cols=line.split()
  if not cols:continue
  if cols[0]=="FIX":data[int(cols[1])]=(cols[4] if int(cols[1])<4 else cols[3])
  if cols[0]=="LIVE":share=cols[-1]
  if cols[0]=="RESULT":
   print("|"+"|".join([name,cols[1],*data,share,cols[13],cols[15]])+"|")
   data=["-"]*6

