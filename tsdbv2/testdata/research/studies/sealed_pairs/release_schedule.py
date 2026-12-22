"""Queue capacity and merge work for the archived 32,768-series fixture."""
from itertools import accumulate

BATCH = 512
SERIES = 32768
# All series are touched once before this threshold, and a hand-off block
# ends on a batch boundary. A full table can overshoot by three batches.
FULL = ((4 << 20) - 96 * SERIES) // (16 * BATCH)
MAX_FULL = FULL + 2048 // BATCH - 1


def table_ends(commits):
    """Inclusive cumulative batch bounds at each table end, with a zero origin."""
    ends = [(0, 0)]
    through = 0
    for c in commits:
        n, rem = divmod(c["Rows"], BATCH)
        assert rem == 0 and c["Tables"] in (1, 2)
        if c["Tables"] == 2:
            # The final partial table is a singleton in these archives.
            lo, hi = max(FULL, n - MAX_FULL), min(MAX_FULL, n - FULL)
            assert lo <= hi
            ends.append((through + lo, through + hi))
        through += n
        ends.append((through, through))
    assert len(ends) == 33 and through == 4096 and commits[-1]["Tables"] == 1
    return ends


def merge_numbers(widths):
    return range(4, len(widths), 4)   # zero-based, MaxParts=4, one partition


def saturated(first_pair, release):
    """Each ordinary pair leaves one ready table. An eligible credit admits two."""
    widths = []
    left = 32
    while left:
        i = len(widths)
        if i + 1 < first_pair:
            width = 1
        elif not widths or widths[-1] == 1:
            width = 2
        else:
            # Previous commit (index i-1) was a pair. Only a merge can return credit.
            width = 2 if release and i >= 5 and (i-1) % 4 == 0 else 1
        width = min(width, left)
        widths.append(width)
        left -= width
    return widths


def work(widths, ends):
    cumulative = [0, *accumulate(widths)]
    before = [ends[cumulative[i]] for i in merge_numbers(widths)]
    after = [ends[cumulative[i+1]] for i in merge_numbers(widths)]
    return {
        "commits": len(widths), "pairs": widths.count(2),
        "pair_at_merge": [i+1 for i in merge_numbers(widths) if widths[i] == 2],
        "credit_used_at": [i+1 for i in merge_numbers(widths) if widths[i:i+2] == [2, 2]],
        "before_tables": [cumulative[i] for i in merge_numbers(widths)],
        "through_tables": [cumulative[i+1] for i in merge_numbers(widths)],
        "old_rows": [BATCH * sum(v[k] for v in before) for k in (0, 1)],
        "all_merge_rows": [BATCH * sum(v[k] for v in after) for k in (0, 1)],
        "qvp_manifest_syncs": 2 * (len(widths) + len(after)),
    }


def table_memory_floor():
    # amd64 seriesBuf is 136 B; four embedded rows add another 64 B.
    # The first seven chunks contain 1..64 slots, then capacity grows by 128.
    first = 127
    full_chunks = (SERIES - first + 127) // 128
    other = first * 200 + 8 * SERIES + (7 + full_chunks) * 24
    # 25,600-byte backing arrays enter the 27,264-byte size class in Go 1.26.5.
    return {"slots": first + 128 * full_chunks, "chunks": 7 + full_chunks,
            "payload_floor": full_chunks * 25600 + other,
            "heap_floor": full_chunks * 27264 + other}
