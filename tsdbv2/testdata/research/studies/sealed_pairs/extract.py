"""Extract queue timing bounds from the archived e019a6b Windows Go trace."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess


# Each entry is a distinct QueryPerformanceCounter call in this revision.
CLOCK_SITES = {
    ("sealLocked", "22"): "attempt",
    ("sealLocked", "34"): "waited",
    ("sealLocked", "38"): "before_enqueue",
    ("flushLoop", "105"): "after_pop",
    ("flushLoop", "108"): "commit_end",
}
CLOCK_CALLER = re.compile(r"/tsdbv2\.\(\*DB\)\.(sealLocked|flushLoop) @ [^\n]+\n\s+[^\n]+/flush\.go:(\d+)")
TRANSITION = re.compile(r"StateTransition Time=(\d+) GoID=(\d+) (\w+)->(\w+)")


def extract(path):
    dump = subprocess.check_output(["go", "tool", "trace", "-d=parsed", str(path)], encoding="utf-8")
    marks = defaultdict(list)
    after_enqueue = defaultdict(list)
    manifest_calls = set()
    syncs = Counter()
    for event in re.split(r"(?m)(?=^M=)", dump):
        header, _, stacks = event.partition("\n")
        transition = TRANSITION.search(header)
        if not transition:
            continue
        stamp, goroutine, before, after = transition.groups()
        stamp = int(stamp)
        stack = stacks.split("\nStack=\n", 1)[0]
        if before == "Syscall" and goroutine in manifest_calls:
            marks["checkpoint"].append(stamp)
            manifest_calls.remove(goroutine)
        if before != "Running":
            continue
        if after == "Syscall":
            if "/tsdbv2.monotonicNanos @" in stack:
                caller = CLOCK_CALLER.search(stack)
                if caller and caller.groups() in CLOCK_SITES:
                    marks[CLOCK_SITES[caller.groups()]].append((stamp, goroutine))
            if "syscall.FlushFileBuffers @" in stack and "/tsdbv2.(*DB).commit @" in stack:
                if "/tsdbv2.(*archiveStore).append @" in stack:
                    syncs["qvp"] += 1
                if "/tsdbv2.(*manifest).append @" in stack:
                    syncs["manifest"] += 1
                    if "/tsdbv2.(*DB).publishFlush @" in stack:
                        manifest_calls.add(goroutine)
            if "/tsdbv2.(*wal).append @" in stack and "/tsdbv2.(*DB).drain @" in stack:
                after_enqueue[goroutine].append(stamp)
        elif after == "Waiting" and "sync.(*Cond).Wait" in header and "/tsdbv2.(*DB).Flush @" in stack:
            # The explicit final Flush waits on the queue after sealActive returns.
            if "/tsdbv2.(*DB).waitIngest @" not in stack and "/tsdbv2.(*DB).sealLocked @" not in stack:
                after_enqueue[goroutine].append(stamp)

    first = marks["attempt"][0][0]
    waits = [stamp for stamp, _ in marks["waited"]]
    rows = []
    for (attempt, _), (pre, worker), (take, _), (end, _), ack in zip(
        marks["attempt"], marks["before_enqueue"], marks["after_pop"], marks["commit_end"],
        marks["checkpoint"], strict=True,
    ):
        # The worker's next block (or final Flush wait) is certainly after enqueue.
        posts = after_enqueue[worker]
        post = posts[bisect_right(posts, pre)]
        waited = bisect_right(waits, pre) - bisect_right(waits, attempt)
        if waited not in (0, 1) or not (attempt <= pre < min(take, post) and take < ack < end):
            raise ValueError("inconsistent queue or checkpoint timestamps")
        rows.append([waited, pre - first, post - first, take - first, ack - first, end - first])
    if not rows or sum(row[0] for row in rows) != len(waits) or manifest_calls:
        raise ValueError("incomplete trace")
    return {
        "sha256": sha256(path.read_bytes()).hexdigest(), "unit": "ns since first seal attempt",
        "columns": ["blocked", "before_enqueue", "after_enqueue", "after_pop", "manifest_return", "commit_end"],
        "online_file_syncs": dict(syncs), "tables": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    ledger = extract(args.trace)
    # Keep one row per table so queue boundaries can be reviewed directly.
    rows = ledger.pop("tables")
    print(json.dumps(ledger, indent=2)[:-2] + ',\n  "tables": [')
    print(",\n".join("    " + json.dumps(row) for row in rows))
    print("  ]\n}")
