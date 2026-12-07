"""Prepare the independent 2017 meter window and predict automatic seal counts."""
import argparse
import csv
import json
import math
import sys
import tempfile
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path.insert(0, str(HERE.parent / "archive_profile"))
from field_inputs import BDG_SHA, Panel, sha, timestamp

NAME = "bdg-2017"
DEFAULT_SOURCE = REPO / "bin/audit/v2spike/_field-series-20261207/sources/electricity.csv"
DEFAULT_CACHE = REPO / "bin/audit/v2spike/ingest-waits"
PARTITION_NS = 31 * 86400 * 10**9
MEMTABLE_BYTES = 32 << 20
BLOCK_ROWS = 2048


def prepare(source, dest):
    if sha(source) != BDG_SHA:
        raise ValueError("electricity.csv differs from the archived field source")
    dest.mkdir(parents=True, exist_ok=True)
    blank = nonfinite = hours = 0
    partitions = set()
    with tempfile.TemporaryFile() as body, source.open(encoding="utf-8-sig", newline="") as f:
        panel = Panel(body)
        rows = csv.reader(f)
        header, *tags = next(rows)
        if header != "timestamp" or len(set(tags)) != len(tags) or not all(tags):
            raise ValueError("bad meter columns")
        previous = ""
        for date, *cells in rows:
            if not "2017-01-01" <= date < "2018-01-01":
                continue
            if date <= previous or len(cells) != len(tags):
                raise ValueError(f"bad hour: {date}")
            previous = date
            ts = timestamp(datetime.fromisoformat(date))
            before = panel.rows
            for tag, cell in zip(tags, cells, strict=True):
                if not cell:
                    blank += 1
                    continue
                value = float(cell)
                if not math.isfinite(value):
                    nonfinite += 1
                    continue
                panel.add(tag, ts, value)
            if panel.rows != before:
                hours += 1
                partitions.add(ts // PARTITION_NS)
        with tempfile.TemporaryDirectory(dir=dest) as tmp:
            packed = Path(tmp) / (NAME + ".bin")
            metadata = panel.save(packed)
            packed.replace(dest / packed.name)
    # Size is checked at the end of a worker block. A single 512-row writer
    # never hands off more than BLOCK_ROWS at once. A partial final table drains on Flush.
    min_rows = (MEMTABLE_BYTES - 96 * metadata["tags"] + 15) // 16
    max_rows = (MEMTABLE_BYTES + 15) // 16 + BLOCK_ROWS - 1
    count = metadata["rows"]
    forecast = dict(
        source_sha256=BDG_SHA, panel=metadata, nonempty_hours=hours,
        blanks=blank, nonfinite=nonfinite, partitions=len(partitions),
        rows_per_auto_seal=[min_rows, max_rows],
        auto_seals=[count // max_rows, count // min_rows],
    )
    (dest / "forecast.json").write_text(json.dumps(forecast, indent=2) + "\n", encoding="utf-8")
    return forecast


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--out", type=Path, default=DEFAULT_CACHE)
    args = parser.parse_args()
    print(json.dumps(prepare(args.source, args.out), indent=2))
