"""Summarize completed pprof cases by exclusive execution stage."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re

SAMPLE = re.compile(r"^\s*(\d+(?:\.\d+)?)ms\s{2,}(\S.*)$")
TOTAL = re.compile(r"Total samples = (\d+(?:\.\d+)?)ms")


def stage(stack):
    if "(*DB).flushLoop" in stack:
        if "(*DB).mergeParts" in stack:
            return "merge"
        return "flush"
    if "(*DB).ingestLoop" in stack:
        if "(*DB).appendWALAndPublish" in stack:
            return "ingest_wal_and_publish"
        return "ingest_memtable_and_frame"
    if "(*dbJournal).writeLoop" in stack:
        return "shared_wal"
    if any(marker in stack for marker in ("(*DB).WriteBatch", "(*DB).writeValueBatch")):
        return "admission"
    if "runtime.gcBgMarkWorker" in stack:
        return "background_gc"
    if any(marker in stack for marker in ("feedWriteProfile", "profileFixtures.")):
        return "driver"
    return "other"


HOT = {
    "tag_resolve": "(*catalog).resolve",
    "memtable_append": "memtable.(*Table).Append",
    "slot_alloc": "(*memSeries).alloc",
    "series_index_add": "(*memSeries).add",
    "series_index_order": "(*memSeries).sorted",
    "ordered_rows": "(*tableBuffer).rowsForFlush",
    "timestamp_sort": "engine.sortedRows",
    "frame_add": "(*frameBuilder).add",
    "wal_append": ("(*Log).Append", "(*Shared).Append"),
    "wal_request": "(*dbJournal).append",
    "windows_file_write": "syscall.WriteFile",
    "windows_file_sync": "syscall.FlushFileBuffers",
    "column_encode": "(*columnEncoder).appendWords",
    "zstd_encode": "zstd.(*Encoder).EncodeAll",
    "merge_advance": "(*partCursor).advance",
    "merge_heap_down": "container/heap.down",
    "text_admission": "(*DB).enqueueText",
    "text_payload": "(*DB).appendTextBatch",
    "gc_assist": "runtime.gcAssistAlloc",
    "gc_scan": "runtime.scanObject",
}


def summed_samples(path):
    stages, hot = Counter(), Counter()
    text = path.read_text(encoding="utf-8")
    for trace in text.split("-----------+"):
        lines = trace.splitlines()
        if len(lines) < 2:
            continue
        m = SAMPLE.match(lines[1])
        if m is None:
            continue
        weight = float(m.group(1))
        stack = "\n".join([m.group(2), *lines[2:]])
        stages[stage(stack)] += weight
        for name, targets in HOT.items():
            options = (targets,) if isinstance(targets, str) else targets
            if any(target in stack for target in options):
                hot[name] += weight
    total = float(TOTAL.search(text).group(1))
    if abs(sum(stages.values()) - total) > 1:
        raise ValueError(f"{path}: parsed {sum(stages.values())}ms of {total}ms")
    return dict(total_ms=total, stage_ms=dict(stages), cumulative_ms=dict(hot))


def block_ms(path):
    if not path.exists():
        return {}
    stats = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split()
        if len(fields) < 6 or not fields[4].endswith("%"):
            continue
        stats[fields[5].rsplit("/", 1)[-1]] = float(fields[3].removesuffix("ms"))
    return {name: stats.get(name) for name in (
        "engine.(*DB).reserveBatch", "engine.(*DB).reserveWriteBlock", "engine.(*DB).sealLocked",
        "engine.(*DB).waitWALBudget", "engine.(*dbJournal).append", "engine.(*tableFlush).waitLocked",
    )}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--controls", type=Path)
    args = parser.parse_args()
    result = {"build": json.loads((args.out / "build.json").read_bytes()), "cases": {}}
    field = args.out / "field-input.json"
    if field.is_file():
        result["field_input"] = json.loads(field.read_bytes())
    for path in sorted(args.out.glob("*/result.json")):
        job = path.parent
        if not (job / "cpu-traces.txt").is_file() or not (job / "block-cum.txt").is_file():
            continue
        case = json.loads(path.read_bytes())
        case.update(cpu=summed_samples(job / "cpu-traces.txt"), block_cumulative_ms=block_ms(job / "block-cum.txt"))
        result["cases"][job.name] = case
    if args.controls:
        build = json.loads((args.controls / "build.json").read_bytes())
        if build != result["build"]:
            raise ValueError("timing controls use a different baseline or environment")
        result["timing_controls"] = {
            path.parent.name: json.loads(path.read_bytes())
            for path in sorted(args.controls.glob("*/result.json"))
        }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
