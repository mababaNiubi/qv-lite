import sys
from pathlib import Path
w=Path('_audit/codec30').resolve()
s=w/'tsdbv2/testdata/research/studies'
sys.path[:0]=[str(s/'write_pprof'),str(s/'ingest_waits')]
import capture,panel
capture.prepare_panel(w/'source.csv',w)
panel.prepare(w/'source.csv',w)
