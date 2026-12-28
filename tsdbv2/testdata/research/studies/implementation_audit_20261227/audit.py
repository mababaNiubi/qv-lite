"""Run from the repository root. Failed contract checks intentionally return nonzero."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

here = Path(__file__).resolve().parent
root = here.parents[4]
v = root / "tsdbv2"
s = here.parent


def files():
    snapshots = json.loads((s / "read_window_20261227/verified.json").read_bytes())
    sums = [0, 0, 0]
    for name in ["field", "bdg", "building-all"]:
        original = json.loads((s / "run_layout_20261227" / f"base_{name}.json").read_bytes())
        research = json.loads((s / "three_way_20261226" / f"{name}.m.json").read_bytes())
        cases = original, snapshots[name + "/on"], research
        assert len({item["check"]["visible"] for item in cases}) == 1
        assert all(item["check"]["parts"] == item["check"]["partitions"] for item in cases)
        assert len({item["check"]["parts"] for item in cases}) == 1
        print(name, original["check"]["visible"], "points")
        for j, (tag, sample) in enumerate(zip(["P2", "P6-on", "M"], cases)):
            inventory = sample["files"]
            sizes = [sum(vec[k] for path, vec in inventory.items() if not path.endswith(".wal")) for k in range(2)]
            qvp = sum(vec[0] for path, vec in inventory.items() if path.endswith(".qvp"))
            wal = sum(vec[0] for path, vec in inventory.items() if path.endswith(".wal"))
            sums[j] += sizes[0]
            print(tag, "length, allocated, QVP, WAL", *sizes, qvp, wal)
    print("P2 P6-on M", *sums)


def main():
    digest = hashlib.sha256()
    for path in sorted(v.rglob("*.go")):
        if "testdata" in path.parts or path.name.endswith("_test.go"):
            continue
        digest.update(path.relative_to(v).as_posix().encode() + b"\0")
        digest.update(path.read_bytes().replace(b"\r\n", b"\n") + b"\0")
    print("tsdbv2 production Go SHA-256 (LF)", digest.hexdigest(), flush=True)
    files()
    if "--files" in sys.argv:
        return
    study = root / "bin/audit" / here.name
    study.mkdir(parents=True, exist_ok=True)
    overlay = study / "overlay.json"
    target = v / "internal/engine/implementation_audit_test.go"
    if target.exists():
        raise FileExistsError(target)
    overlay.write_text(json.dumps({"Replace": {str(target): str(here / "audit_test.go")}}), encoding="utf-8")
    sys.stdout.flush()
    sys.exit(subprocess.call(["go", "test", "-overlay", str(overlay), "./tsdbv2/internal/engine",
                              "-run", "^TestAudit", "-count=1", "-v", "-timeout=1m"], cwd=root))


if __name__ == "__main__":
    main()
