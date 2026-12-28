from driver import *
from compare import bench
with tempfile.TemporaryDirectory() as td:
 t=Path(td)
 build(t)
 bench(t,'hourly-strict','vm',1)
