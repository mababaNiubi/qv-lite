"""Keep the published series names and actual observations for two nested calendar windows."""
import calendar
import csv
import gzip
import math
import shutil
import struct
import tempfile
from collections import Counter
from contextlib import ExitStack
from datetime import datetime
from run import sha

ROW = struct.Struct("<qId")
BDG_SHA = "039d909d8981e2d69eaeb366144e6ab7e84fa5e7e216aee42bddd95384a66418"


class Panel:
    def __init__(self, body):
        self.body = body
        self.ids = {}
        self.rows = 0

    def add(self, name, timestamp, value):
        idx = self.ids.setdefault(name, len(self.ids))
        self.body.write(ROW.pack(timestamp, idx, value))
        self.rows += 1

    def save(self, path):
        if not self.rows:
            raise ValueError(f"no data in {path}")
        self.body.seek(0)
        with path.open("xb") as out:
            out.write(struct.pack("<4sIQ", b"PAN1", len(self.ids), self.rows))
            for name in self.ids:
                b = name.encode("utf-8")
                out.write(struct.pack("<H", len(b)) + b)
            shutil.copyfileobj(self.body, out, 1 << 20)
        return {"tags": len(self.ids), "rows": self.rows, "panel_sha256": sha(path)}


def timestamp(dt):
    return calendar.timegm(dt.timetuple()) * 10**9


def meter_rows(path, month, quarter):
    ignored = Counter()
    with path.open(encoding="utf-8-sig", newline="") as src:
        rows = csv.reader(src)
        stamp, *tags = next(rows)
        if stamp != "timestamp" or len(tags) != len(set(tags)) or not all(tags):
            raise ValueError("invalid meter column names")
        previous = ""
        for row in rows:
            date = row[0]
            if date <= previous:
                raise ValueError(f"unordered meter time {date}")
            previous = date
            if not "2016-01-01" <= date < "2016-04-01":
                continue
            if len(row) != 1 + len(tags):
                raise ValueError(f"invalid meter row {date}")
            t = timestamp(datetime.fromisoformat(date))
            january = date < "2016-02-01"
            for tag, cell in zip(tags, row[1:], strict=True):
                if not cell:
                    ignored["blank"] += 1
                    continue
                value = float(cell)
                if not math.isfinite(value):
                    ignored["nonfinite"] += 1
                    continue
                quarter.add(tag, t, value)
                if january:
                    month.add(tag, t, value)
    return dict(ignored)


def weather_rows(path, month, quarter):
    # Only the requested quarter and element remain in memory. Stations are
    # ordered by published ID within a day for consistent ingestion order.
    days = {}
    ignored = Counter()
    with gzip.open(path, "rb") as src:
        for line in src:
            if b",TMAX," not in line:
                continue
            station, date, element, raw, _, quality, _, _ = line.rstrip(b"\r\n").split(b",")
            if element != b"TMAX" or not b"20240101" <= date < b"20240401":
                continue
            if len(station) != 11:
                raise ValueError("invalid GHCN station ID")
            if quality.strip() or raw == b"-9999":
                ignored["quality_or_missing"] += 1
                continue
            by_station = days.setdefault(date, {})
            value = int(raw)
            if station in by_station:
                if by_station[station] != value:
                    raise ValueError(f"conflicting station-day {station!r} {date!r}")
                ignored["identical_duplicates"] += 1
            by_station[station] = value
    for date, stations in sorted(days.items()):
        t = timestamp(datetime.strptime(date.decode("ascii"), "%Y%m%d"))
        for station, tenths in sorted(stations.items()):
            tag = station.decode("ascii")
            value = tenths / 10
            quarter.add(tag, t, value)
            if date < b"20240201":
                month.add(tag, t, value)
    return dict(ignored)


def prepare(source, source_file, dest):
    names = {"bdg": ("bdg-2016-01", "bdg-2016-q1"), "ghcn": ("ghcn-2024-01", "ghcn-2024-q1")}
    digest = sha(source_file)
    if source == "bdg" and digest != BDG_SHA:
        raise ValueError("electricity.csv differs from its Git LFS SHA-256")
    with ExitStack() as stack:
        panels = [Panel(stack.enter_context(tempfile.TemporaryFile())) for _ in range(2)]
        excluded = (meter_rows if source == "bdg" else weather_rows)(source_file, *panels)
        result = {name: panel.save(dest/(name+".bin")) for name, panel in zip(names[source], panels, strict=True)}
    return {"source_sha256": digest, "source_bytes": source_file.stat().st_size,
            "excluded_q1": excluded, "panels": result}
