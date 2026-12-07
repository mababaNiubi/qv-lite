"""Read the pinned public measurements. Times are UTC seconds, trade milliseconds, or sample indices."""

import csv
import hashlib
import io
import json
import struct
import urllib.request
import zipfile
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


HERE = Path(__file__).resolve().parent


def verify_sources(cache, fetch, manifest=HERE / "sources.json", files=None):
    cache.mkdir(parents=True, exist_ok=True)
    for item in json.loads(manifest.read_text()):
        if files is not None and item["file"] not in files:
            continue
        path = cache / item["file"]
        if not path.exists() and fetch:
            url = item["url"]
            headers = {}
            if "deflate_range" in item:
                start, end = item["deflate_range"]
                span = f"{start}-{end}"
                url += "?slice=" + span
                headers = {"Range": "bytes=" + span, "Accept-Encoding": "identity"}
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=90) as response:
                if headers and response.headers.get("Content-Range") != f"bytes {span}/{item['archive_bytes']}":
                    raise ValueError(f"Wrong archive range for {path.name}")
                data = response.read()
            if headers:
                data = zlib.decompress(data, -15)
                if f"{zlib.crc32(data):08x}" != item["crc32"]:
                    raise ValueError(f"Wrong ZIP member CRC for {path.name}")
            if hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ValueError(f"Published contents have changed for {path.name}")
            path.write_bytes(data)
        if not path.exists():
            raise FileNotFoundError(f"{path} is missing. Use --fetch to populate the cache.")
        with path.open("rb") as fp:
            if hashlib.file_digest(fp, "sha256").hexdigest() != item["sha256"]:
                raise ValueError(f"Snapshot mismatch for {path.name}")


@dataclass
class Series:
    name: str
    fit: list       # Each segment is a pair (timestamps, values). Never predict across segments.
    check: list
    unit: str
    lag_band: tuple = ()


def second(value):
    return int(datetime.fromisoformat(value.rstrip("Z")).replace(tzinfo=timezone.utc).timestamp())


def regular(values):
    return [(range(len(values)), values)]


def segments(points, max_gap=None):
    result = []
    for t, x in points:
        if not result or (max_gap is not None and t - result[-1][0][-1] > max_gap):
            result.append(([], []))
        ts, xs = result[-1]
        if ts and t < ts[-1]:
            raise ValueError("Unordered input")
        ts.append(t)
        xs.append(x)
    return result


def mat_elements(buf):
    # These four MATLAB v5 files contain uncompressed, little-endian real doubles.
    pos = 0
    while pos < len(buf):
        tag, size = struct.unpack_from("<II", buf, pos)
        if tag >> 16:  # Small element, including names of up to four bytes.
            yield tag & 65535, buf[pos + 4:pos + 4 + (tag >> 16)]
            pos += 8
        else:
            yield tag, buf[pos + 8:pos + 8 + size]
            pos += 8 + (size + 7) // 8 * 8


def bearing(cache, n):
    data = (cache / f"{n}.mat").read_bytes()
    if data[126:128] != b"IM":
        raise ValueError("Unexpected MAT endianness")
    for kind, block in mat_elements(memoryview(data)[128:]):
        if kind != 14:
            continue
        fields = list(mat_elements(block))
        if bytes(fields[2][1]) != f"X{n:03}_DE_time".encode():
            continue
        rows, cols = struct.unpack("<ii", fields[1][1])
        if cols != 1 or fields[3][0] != 9 or len(fields[3][1]) != rows * 8:
            raise ValueError("Unexpected MAT array")
        return [value for value, in struct.iter_unpack("<d", fields[3][1])]
    raise ValueError(f"No drive-end record in {n}.mat")


def ecg(cache, n):
    header = (cache / f"{n}.hea").read_text().splitlines()
    meta, lead = header[0].split(), header[1].split()
    if meta[1:3] != ["2", "360"] or lead[1] != "212":
        raise ValueError("Unexpected ECG format")
    data = (cache / f"{n}.dat").read_bytes()
    if len(data) != 3 * int(meta[3]):
        raise ValueError("Unexpected ECG length")
    # Each three-byte group holds two 12-bit ADC readings. Only use the first lead.
    raw = [(a | ((b & 15) << 8)) for a, b, _ in struct.iter_unpack("BBB", data)]
    raw = [v if v < 2048 else v - 4096 for v in raw]
    if raw[0] != int(lead[5]) or (sum(raw) - int(lead[6])) % 65536:
        raise ValueError("ECG lead checksum failed")
    def window(minute):
        start = minute * 60 * 360
        return segments(((i, raw[i]) for i in range(start, start + 120 * 360) if raw[i] != -2048), 1)
    return Series(f"ecg-{n}", window(0), window(20), "ADC count", (180, 540))


def load(cache, *, plaid_ids=(1, 6, 123), bearings=True):
    with zipfile.ZipFile(cache / "occupancy.zip") as archive:
        def room(filename, col):
            with archive.open(filename) as fp:
                rows = csv.reader(io.TextIOWrapper(fp))
                header = next(rows)
                # Each data row also has an initial row number absent from the header.
                idx = header.index(col) + 1
                return segments(((second(r[1]), float(r[idx])) for r in rows), 90)
        for col, unit in [("Occupancy", "state"), ("Temperature", "degC")]:
            yield Series("office-" + col, room("datatraining.txt", col), room("datatest2.txt", col), unit)

    for station in ("9414290", "8518750"):
        obs = json.loads((cache / f"tide-{station}.json").read_bytes())["data"]
        valid = [(second(r["t"]), float(r["v"])) for r in obs
                 if r["q"] == "v" and r["f"] == "0,0,0,0" and r["v"] != ""]
        cut = second("2023-03-16")
        yield Series("tide-" + station, segments((p for p in valid if p[0] < cut), 360),
                     segments((p for p in valid if p[0] >= cut), 360), "m", (100, 150))

    meter_rows = {key: [[], []] for key in ["residential3_grid_import", "residential3_pv",
                                             "residential4_grid_import", "residential4_pv"]}
    with (cache / "meters.csv").open() as fp:
        for row in csv.DictReader(fp):
            year = row["utc_timestamp"][:4]
            if year not in ("2016", "2017"):
                continue
            markers = {k.strip().lower() for k in row["interpolated"].replace("|", ";").split(";")}
            for key, years in meter_rows.items():
                col = "DE_KN_" + key
                if row[col] and col.lower() not in markers:
                    years[int(year) - 2016].append((second(row["utc_timestamp"]), float(row[col])))
    for key, (train, test) in meter_rows.items():
        yield Series(key, segments(train, 3600), segments(test, 3600), "kWh")

    def frequency(offset):
        records = json.loads((cache / f"frequency-{offset}.json").read_bytes())["result"]["records"]
        if len(records) != 7200:
            raise ValueError("Incomplete NESO window")
        return segments(((second(r["dtm"]), r["f"]) for r in records), 1)
    yield Series("grid-frequency", frequency(0), frequency(1209600), "Hz")

    def trades(day, col):
        with zipfile.ZipFile(cache / f"LTCBTC-aggTrades-2023-01-{day}.zip") as archive:
            with archive.open(archive.namelist()[0]) as fp:
                return segments((int(r[5]), float(r[col])) for r in csv.reader(io.TextIOWrapper(fp)))
    for col, unit in [(1, "BTC/LTC"), (2, "LTC")]:
        yield Series("trade-" + ("price" if col == 1 else "quantity"),
                     trades("05", col), trades("12", col), unit)

    meta = json.loads((cache / "plaid-meta.json").read_bytes())
    for n in plaid_ids:
        if meta[str(n)]["header"]["sampling_frequency"] != "30000Hz":
            raise ValueError("Unexpected PLAID sampling rate")
        with (cache / f"plaid-{n}.csv").open() as fp:
            columns = list(zip(*((float(a), float(v)) for a, v in csv.reader(fp))))
        for col, unit in zip(columns, ("A", "V")):
            half = len(col) // 2
            yield Series(f"plaid-{n}-{unit}", regular(col[:half]), regular(col[half:]), unit, (500, 500))

    for n in (100, 208):
        yield ecg(cache, n)
    if not bearings:
        return
    for n, others in [(97, (98, 99)), (105, (106, 107))]:
        values = bearing(cache, n)
        half = len(values) // 2
        train = regular(values[:half])
        yield Series(f"bearing-{n}", train, regular(values[half:]), "source acceleration")
        for other in others:
            yield Series(f"bearing-{n}-to-{other}", train, regular(bearing(cache, other)), "source acceleration")
