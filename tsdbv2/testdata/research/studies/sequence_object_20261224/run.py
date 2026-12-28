from pathlib import Path
import sys,subprocess,tempfile
p=Path(__file__).resolve().parent
with tempfile.TemporaryDirectory() as d:
 exe=Path(d)/'obj.exe'
 subprocess.run(['go','build','-o',exe,*sorted(p.glob('*.go'))],check=True)
 with (p/(sys.argv[1]+'.csv')).open('wb') as f:subprocess.run([exe,p.parent/'block_values_20261224',sys.argv[1]],stdout=f,check=True)
