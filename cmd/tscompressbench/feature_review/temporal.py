"""Time order diagnostics and exact input export for TestTemporalShapeFiles."""

import argparse
import csv
import hashlib
import io
import json
import re
import statistics
import struct
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from samples import HERE, Series, load, regular, second, segments, verify_sources


HYPNOGRAMS = {
    "SC4001EC-Hypnogram.edf": "a4cf67694ade1b52a0ddd06d5817fd45d2d3e8bac5302f640f3e9cfbbf12a996",
    "SC4011EH-Hypnogram.edf": "5bbf7b4ed8a95c8d20e4347b08c2ded2ee21e2dac4680dedf629795adc2edc83",
}
POWER_HASH = "4259c9d7ece5dbee9ab8d53682baac68d791c864f0f64a52b4043cb3b90894b7"
POWER_URL = "https://archive.ics.uci.edu/static/public/235/individual+household+electric+power+consumption.zip"
SLEEP_URL = "https://physionet.org/files/sleep-edfx/1.0.0/sleep-cassette/"
ETT2_URL = "https://raw.githubusercontent.com/zhouhaoyi/ETDataset/main/ETT-small/ETTm2.csv"
ETT2_HASH = "db973ca252c6410a30d0469b13d696cf919648d0f3fd588c60f03fdbdbadd1fd"


def checked_file(path, expected, fetch, url, zipped=False):
    if not path.exists() and fetch:
        with urllib.request.urlopen(url, timeout=120) as response:
            data = response.read()
        if zipped:
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                data = archive.read(path.name)
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"Published snapshot changed for {path.name}")
        path.write_bytes(data)
    with path.open("rb") as fp:
        if hashlib.file_digest(fp, "sha256").hexdigest() != expected:
            raise ValueError(f"Snapshot mismatch for {path.name}")
    return path


def sleep_states(path):
    data = path.read_bytes()
    start = int(data[184:192])
    if data[256:272].strip() != b"EDF Annotations":
        raise ValueError("Missing EDF annotations")
    # The alphabet is fixed for both people. '?' remains an explicit source label.
    alphabet = "W1234R?"
    points = []
    for tal in data[start:].split(b"\0"):
        if not tal or tal == b"+0\x14\x14":
            continue
        match = re.fullmatch(rb"\+(\d+)\x15(\d+)\x14Sleep stage ([W1234R?])\x14", tal)
        if not match:
            raise ValueError(f"Unexpected stage annotation {tal!r}")
        t, duration = map(int, match.groups()[:2])
        if t % 30 or duration % 30 or duration <= 0:
            raise ValueError("Stage outside 30-second epoch grid")
        if points and t <= points[-1][0]:
            raise ValueError("Overlapping stage annotations")
        code = alphabet.index(match[3].decode())
        points.extend((j, code) for j in range(t, t+duration, 30))
    return segments(points, 30)


def power_weeks(path, include_2010=False):
    # Cross-season check and a second winter. Dates are local meter times, away from DST changes.
    checks = [("2007-07", "summer"), ("2008-01", "winter"), ("2009-07", "2009july")]
    if include_2010:
        checks.extend([("2010-07", "2010july"), ("2010-10", "2010oct")])
    weeks = ["2007-01"] + [date for date, _ in checks]
    wanted = {f"{d}/{int(m)}/{y}": i for i, w in enumerate(weeks)
              for y, m in [w.split("-")] for d in range(1, 8)}
    cols = [("active-power", 2, "kW", 3), ("reactive-power", 3, "as published", 3),
            ("minute-voltage", 4, "V", 2)]
    data = {name: [[] for _ in weeks] for name, *_ in cols}
    with path.open() as fp:
        next(fp)
        for line in fp:
            date, sep, rest = line.partition(";")
            if date not in wanted:
                continue
            rows = (date + sep + rest).strip().split(";")
            day, month, year = date.split("/")
            t = second(f"{year}-{month.zfill(2)}-{day.zfill(2)}T{rows[1]}")
            for name, idx, *_ in cols:
                if rows[idx] not in ("?", ""):
                    data[name][wanted[date]].append((t, float(rows[idx])))
    for name, _, unit, places in cols:
        train, *held_out = [segments(points, 60) for points in data[name]]
        if not train or not all(held_out):
            raise ValueError("Incomplete meter date selection")
        for (_, suffix), check in zip(checks, held_out):
            yield Series(name+"-"+suffix, train, check, unit), "float", places, 1


def transformer_holdout(path):
    # Fixed months and fields, selected before checking this second-stage rule.
    months = ("2017-01", "2018-01")
    fields = {name: [[], []] for name in ("HUFL", "OT")}
    with path.open() as fp:
        for row in csv.DictReader(fp):
            month = row["date"][:7]
            if month in months:
                for name, windows in fields.items():
                    windows[months.index(month)].append((second(row["date"]), float(row[name])))
    for name, windows in fields.items():
        train, check = (segments(w, 900) for w in windows)
        if not train or not check:
            raise ValueError("Missing ETT month")
        yield Series("ett2-2018jan-"+name, train, check, "source units"), "float", 3, 1


def series_inputs(root, fetch, packet_holdout=False):
    verified = root / "feature-review-v1"
    sources = json.loads((HERE/"sources.json").read_bytes())
    selected = {s["file"] for s in sources if not s["file"].endswith(".mat") and s["file"] != "plaid-6.csv"}
    verify_sources(verified, fetch, files=selected)
    plaid_fit = {}
    for s in load(verified, plaid_ids=(1, 123), bearings=False):
        if s.name == "office-Occupancy":
            yield s, "bool", 0, 1
        elif s.name.startswith("ecg"):
            yield s, "int", 0, 360
        elif s.name.startswith("plaid"):
            plaid_fit[s.name] = s.fit
            yield s, "float", 2 if s.unit == "A" else 6, 30000
        elif s.name.startswith("trade"):
            yield s, "float", 6 if s.name.endswith("price") else 3, 1000
        else:
            yield s, "float", 3, 1
    power = checked_file(root / "household_power_consumption.txt", POWER_HASH, fetch, POWER_URL, True)
    yield from power_weeks(power, packet_holdout)
    if packet_holdout:
        ett = checked_file(root / "ETTm2.csv", ETT2_HASH, fetch, ETT2_URL)
        yield from transformer_holdout(ett)
    extra = root / "time-shape-review"
    extra.mkdir(exist_ok=True)
    nights = [sleep_states(checked_file(extra / name, digest, fetch, SLEEP_URL+name))
              for name, digest in HYPNOGRAMS.items()]
    yield Series("sleep-stage", nights[0], nights[1], "state ID"), "int", 0, 1
    # First record of each device class from another house, by numeric ID.
    # Reuse the reference household for fitting. The entire new record is held out.
    verify_sources(extra, fetch, HERE / "temporal_sources.json")
    for n, reference_id in ((12, 1), (193, 123)):
        with (extra / f"plaid-{n}.csv").open() as fp:
            columns = list(zip(*((float(a), float(v)) for a, v in csv.reader(fp))))
        for xs, unit, places in zip(columns, ("A", "V"), (2, 6)):
            name = f"plaid-{n}-{unit}"
            yield Series(name, plaid_fit[f"plaid-{reference_id}-{unit}"], regular(xs), unit,
                         (500, 500)), "float", places, 30000


def quantile(sorted_values, fraction):
    return sorted_values[int((len(sorted_values)-1)*fraction)]


def reference(parts):
    values = sorted(x for _, xs in parts for x in xs)
    moving = sorted(abs(b-a) for _, xs in parts for a, b in zip(xs, xs[1:]) if a != b)
    threshold = quantile(moving, .99) if moving else 0
    tolerance = min(threshold/4, 2*statistics.median(moving)) if moving else 0
    return quantile(values, .05), quantile(values, .95), threshold, tolerance


def efficiency(xs, horizon):
    scores = []
    idle = 0
    for a in range(0, len(xs) - horizon, horizon):
        window = xs[a:a+horizon+1]
        dist = sum(abs(v-u) for u, v in zip(window, window[1:]))
        if dist:
            scores.append(abs(window[-1]-window[0])/dist)
        else:
            idle += 1
    return scores, idle


def profile(parts, ref, categorical):
    lo, hi, jump, tol = ref
    counts = dict(returned=0, stayed=0, other=0)
    examples = {}
    band_starts = 0
    values = []
    runs = []
    deltas = []
    curvature = path = 0.
    endpoint = unequal = equal_ends = pulse = 0
    for ts, xs in parts:
        values.extend(xs)
        start = 0
        for i in range(1, len(xs)):
            d = xs[i]-xs[i-1]
            deltas.append(d)
            if d:
                runs.append(i-start)
                start = i
            if i >= 2:
                curvature += abs(d - (xs[i-1]-xs[i-2]))
                path += abs(d)
            if i >= 2 and i % 2 == 0:
                a, m, b = xs[i-2:i+1]
                if a == b:
                    equal_ends += 1
                    pulse += m != a
                else:
                    unequal += 1
                    endpoint += m == a or m == b
        runs.append(len(xs)-start)
        outs = [(x < lo or x > hi) for x in xs]
        band_starts += sum(out and (i == 0 or not outs[i-1]) for i, out in enumerate(outs))
        i = 3
        while not categorical and jump and i+3 < len(xs):
            before = xs[i-3:i]
            center = statistics.median(before)
            x = xs[i]
            if abs(x-xs[i-1]) <= jump or abs(x-center) <= jump or max(abs(u-center) for u in before) > tol:
                i += 1
                continue
            after = xs[i+1:i+4]
            if max(abs(u-center) for u in after) <= tol:
                kind = "returned"
            elif max(abs(u-x) for u in after) <= tol:
                kind = "stayed"
            else:
                kind = "other"
            counts[kind] += 1
            examples.setdefault(kind, dict(t=ts[i], values=list(xs[i-3:i+4])))
            i += 4
    n = len(values)
    out = dict(n=n, segments=len(parts), levels=len(set(values)), changes=sum(d != 0 for d in deltas),
               same_pct=100*deltas.count(0)/len(deltas), run_median=statistics.median(runs),
               run_max=max(runs))
    if categorical:
        return out
    out.update(range=[min(values), max(values)], band=[lo, hi], out_of_band=sum(x<lo or x>hi for x in values),
               band_excursions=band_starts, negative_deltas=sum(d<0 for d in deltas),
               curvature_ratio=curvature/path if path else None, jump_threshold=jump,
               jump_tolerance=tol, jumps=counts, examples=examples, odd_equals_endpoint=endpoint,
               unequal_endpoints=unequal, odd_differs_when_ends_equal=pulse, equal_endpoints=equal_ends)
    for h in (8,64,512):
        scores, idle = [], 0
        for _, xs in parts:
            s, z = efficiency(xs, h)
            scores.extend(s)
            idle += z
        out[f"path_{h}"] = dict(median=statistics.median(scores) if scores else None,
                                moving_windows=len(scores), idle_windows=idle)
    return out


def export(directory, series, kind, places, ticks_per_second):
    # A segment length followed by (timestamp ns, exact word) pairs. Preserve duplicate timestamps.
    for label, parts in [("fit", series.fit), ("check", series.check)]:
        filename = directory / f"{series.name}.{label}.bin"
        with filename.open("wb") as fp:
            for ts, xs in parts:
                fp.write(struct.pack("<I", len(xs)))
                for t, x in zip(ts, xs):
                    fmt = "<qd" if kind == "float" else "<qq"
                    fp.write(struct.pack(fmt, t*1_000_000_000//ticks_per_second, x if kind == "float" else int(x)))
    fixed_period = series.lag_band[0] if series.lag_band and series.lag_band[0] == series.lag_band[1] else 0
    return dict(name=series.name, kind=kind, places=places, categorical=series.unit in ("state", "state ID"),
                period=fixed_period)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(tempfile.gettempdir()) / "qv-lite-public-column-data")
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--fetch", action="store_true")
    parser.add_argument("--packet-holdout", action="store_true", help="also export the two 2010 meter weeks and January 2018 at ETT station 2")
    args = parser.parse_args()
    args.export.mkdir(parents=True, exist_ok=True)
    manifest, records = [], []
    for s, kind, places, rate in series_inputs(args.root, args.fetch, args.packet_holdout):
        ref = reference(s.fit)
        categorical = s.unit in ("state", "state ID")
        row = dict(name=s.name, unit=s.unit, ticks_per_second=rate,
                   fit=profile(s.fit, ref, categorical), check=profile(s.check, ref, categorical))
        records.append(row)
        manifest.append(export(args.export, s, kind, places, rate))
    (args.export/"manifest.json").write_bytes(json.dumps(manifest, indent=2).encode())
    args.out.write_bytes(("[\n" + ",\n".join(json.dumps(r, allow_nan=False) for r in records) + "\n]\n").encode())
    print(f"{len(records)} cases, {sum(r['check']['n'] for r in records)} held-out values")


if __name__ == "__main__":
    main()
