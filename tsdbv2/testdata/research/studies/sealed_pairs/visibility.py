"""Compare two paired-flush engines and attribute read waits to their actual batch."""
import argparse
from bisect import bisect_left
import gzip
import json
import os
from pathlib import Path
import platform
import subprocess

from study import HERE, build, measure


def replace_once(code, old, new):
    if code.count(old) != 1:
        raise ValueError(f"expected exactly one {old!r}")
    return code.replace(old, new)


def visibility_overlay(source, dest, spec):
    engine = source / "tsdbv2"

    def overlay(name, code):
        path = dest / name
        path.write_text(code, encoding="utf-8")
        spec[str(engine / name)] = str(path)

    def source_text(name):
        return (engine / name).read_text(encoding="utf-8")

    early = "db.waitVisible()" in source_text("query.go")
    method = "waitVisible" if early else "waitIngest"
    for name, family in [("query.go", "four"), ("latest.go", "latest")]:
        overlay(name, replace_once(source_text(name), f"db.{method}()", f'visibilityStudyWait(db, "{family}")'))
    file = "ingest_visibility.go" if early else "ingest.go"
    signature = f"func (db *DB) {method}() error {{"
    before, body = source_text(file).split(signature)
    body, after = body.split("\n}", 1)
    # Both probes sample the target inside the real admission mutex. Every
    # ordinary caller, including Sync and Flush, still invokes its own barrier.
    target = "target := db.freezeTargetLocked()" if early else "target := in.seq"
    body = replace_once(body, target, target + """
	if len(probe) != 0 {
		probe[0].seq = target
		probe[0].at = monotonicNanos()
	}""")
    overlay(file, before + signature.replace("()", "(probe ...*visibilityTarget)") + body + "\n}" + after)
    drain = "err := db.drain(blockTouched)"
    overlay("write.go", replace_once(source_text("write.go"), drain, drain + """
	if err == nil {
		observeBlockPublication(blk.batches)
	}"""))
    template = (HERE / "visibility_probe.go.in").read_text(encoding="utf-8")
    overlay("visibility_study_probe.go", template.replace("db.waitForStudyTarget", f"db.{method}"))
    spec[str(engine / "visibility_study_trace_test.go")] = str(HERE / "visibility_trace_test.go")


def attribute(result):
    trace = result["Tail"]
    ids, times = zip(*trace["Published"])
    assert ids[0] > 0 and ids[-1] == result["Checked"] // 512
    assert all(a < b for a, b in zip(ids, ids[1:]))
    assert all(a <= b for a, b in zip(times, times[1:]))
    seals = trace["SealWaits"] or []

    def seal_overlap(lo, hi):
        return sum(max(0, min(hi, end) - max(lo, start)) for start, end in seals)

    summary = {}
    for family, reads in trace["Reads"].items():
        assert len(reads) == result["Mixed"][family]["Requests"]
        samples, visible_at_capture = [], 0
        for api, end, target, start, capture, wake in reads:
            assert api <= start <= capture <= wake <= end and 0 < target <= ids[-1]
            pub = times[bisect_left(ids, target)]
            assert pub <= wake
            split = max(pub, capture)
            visible_at_capture += pub <= capture
            samples.append(dict(target=target, api=end-api, before=capture-start, pending=split-capture,
                                visible=wake-split, pendingSeal=seal_overlap(capture, split),
                                visibleSeal=seal_overlap(split, wake)))
        slowest = max(samples, key=lambda s: s["api"])
        assert slowest["api"] == result["Mixed"][family]["MaxNS"]
        summary[family] = dict(visibleAtCapture=visible_at_capture, slowest=slowest,
                               total={k: sum(s[k] for s in samples)
                                      for k in ("api", "before", "pending", "visible", "pendingSeal", "visibleSeal")})
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--baseline", type=Path, required=True)
    ap.add_argument("--candidate", type=Path, required=True)
    args = ap.parse_args()
    out = args.out.resolve()
    out.mkdir(parents=True)
    env = dict(os.environ, GOMAXPROCS="4", GOWORK="off")
    sources = {"baseline": args.baseline.resolve(), "candidate": args.candidate.resolve()}
    evidence = dict(go=subprocess.check_output(["go", "version"], text=True).strip(), system=platform.platform(),
                    revisions={k: subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=v, text=True).strip()
                               for k, v in sources.items()}, runs=[])
    ordinary = [("write", ["baseline", "candidate", "candidate", "baseline"]),
                ("mixed", ["candidate", "baseline", "baseline", "candidate"])]
    for traced in (False, True):
        binaries = {k: build(v, out / f"{k}-trace{int(traced)}", env, False,
                             visibility_overlay if traced else None) for k, v in sources.items()}
        plan = [("trace", ["baseline", "candidate"])] if traced else ordinary
        for mode, order in plan:
            for i, version in enumerate(order, 1):
                job = out / f"{mode}-{i}-{version}"
                r = measure(binaries[version], job, dict(env, GOMEMLIMIT="64MiB", QV_PAIR_MIXED=str(int(mode != "write"))))
                if traced:
                    r["attribution"] = attribute(r)
                evidence["runs"].append(dict(mode=mode, version=version, order=i, **r))
                (out / "visibility-results.json.gz").write_bytes(gzip.compress(json.dumps(evidence).encode(), mtime=0))
                print(job.name, r["pairs"], "pairs,", round(r["WriteNS"]/1e6), "ms,", r["disk"]["final"], "bytes", flush=True)


if __name__ == "__main__":
    main()
