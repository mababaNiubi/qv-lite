"""Descriptive fits on chronological holdouts. No bitstream generation or compression benchmark."""

import argparse
import json
import math
import statistics
import struct
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from samples import HERE, load, verify_sources


MASK = (1 << 64) - 1
SIGN = 1 << 63


def word(value):
    return struct.unpack(">Q", struct.pack(">d", value))[0]


def ordered(bits):
    return MASK ^ bits if bits & SIGN else SIGN ^ bits


def to_bits(index):
    return SIGN ^ index if index & SIGN else MASK ^ index


def flat(parts):
    return [x for _, values in parts for x in values]


def qsorted(values, fraction):
    return values[math.floor((len(values) - 1) * fraction)]


def pct(count, size):
    return round(100 * count / size, 4) if size else None


def summary(parts):
    deltas = [b - a for _, x in parts for a, b in zip(x, x[1:])]
    dt = sorted(b - a for t, _ in parts for a, b in zip(t, t[1:]))
    steps = sorted(map(abs, deltas))
    values = flat(parts)
    return dict(rows=len(values), segments=len(parts), distinct_bits=len({word(x) for x in values}),
                equal_pct=pct(deltas.count(0), len(deltas)), down_pct=pct(sum(d < 0 for d in deltas), len(deltas)),
                distinct_numeric_deltas=len(set(deltas)), dt_p10_50_90=[qsorted(dt, p) for p in (.1, .5, .9)],
                same_time_pct=pct(dt.count(0), len(dt)), abs_delta_p90=qsorted(steps, .9))


def fit_lattice(values, smallest_resolved=False):
    # Infer a spacing from distinct measured levels, counting possible skipped levels across gaps.
    levels = sorted(set(values))
    if len(levels) < 3:
        return None
    gaps = [b - a for a, b in zip(levels, levels[1:])]
    if smallest_resolved:
        # Close Float64 neighbours may be two evaluations of one nominal level.
        resolved = [b-a for a, b in zip(levels, levels[1:]) if b-a > math.ulp(a) + math.ulp(b)]
        if not resolved:
            return None
        spacing = min(resolved)
    else:
        spacing = statistics.median(gaps)
    indices = [0]
    for gap in gaps:
        count = round(gap / spacing)
        indices.append(indices[-1] + (count if smallest_resolved else max(1, count)))
    origin = min(range(len(levels)), key=lambda i: abs(levels[i]))
    offset = levels[origin]
    spacing = statistics.median((x - offset) / (i - indices[origin]) for x, i in zip(levels, indices)
                                if i != indices[origin])
    return offset, spacing


def lattice_stats(params, parts, train=None, budget=False):
    offset, spacing = params
    train_lookup = {}
    if train is not None:
        for x in train:
            k = round((x - offset) / spacing)
            train_lookup.setdefault(k, word(x))
    error = []
    step_deltas = []
    matched = missing = 0
    small = Counter()
    planned_bytes = 0
    for _, values in parts:
        prev = None
        for i, x in enumerate(values):
            k = round((x - offset) / spacing)
            if abs(k) >= 1 << 53:
                return {"rejected": "index outside the exact binary64 integer range"}
            approx = offset + k * spacing   # Two binary64 operations. No fused multiply-add.
            bits = word(x)
            ref = ordered(word(approx))
            diff = ordered(bits) - ref
            if to_bits(ref + diff) != bits:
                raise ValueError("Bit reconstruction failed")
            error.append(abs(diff))
            small[diff if -1 <= diff <= 1 else "other"] += 1
            if budget:
                if i % 512 == 0:
                    low = high = k
                    escapes = 0
                low, high = min(low, k), max(high, k)
                escapes += abs(diff) > 1
                count = i % 512 + 1
                if count == 512 or i+1 == len(values):
                    width = (high - low).bit_length()
                    planned_bytes += 28 + (count*width+7)//8 + (2*count+7)//8 + 8*escapes
            if train is not None:
                found = train_lookup.get(k)
                missing += found is None
                matched += found == bits
            if prev is not None:
                step_deltas.append(abs(k - prev))
            prev = k
    error.sort()
    step_deltas.sort()
    n = len(error)
    result = dict(b=offset, s=spacing, rows=n, exact_pct=pct(small[0], n), within1_pct=pct(n-small["other"], n),
                  repair_counts=[small[k] for k in (-1, 0, 1, "other")], ulp_p90=qsorted(error, .9),
                  ulp_max=error[-1], abs_index_delta_p90=qsorted(step_deltas, .9))
    if train is not None:
        result.update(table_keys=len(train_lookup), table_miss_pct=pct(missing, n),
                      table_exact_pct=pct(matched, n))
    if budget:
        result.update(planned_bytes=planned_bytes, planned_bytes_per_row=planned_bytes/n)
    return result


def decimal_control(parts, places):
    scale = 10 ** places
    diffs, repairs = [], []
    for _, xs in parts:
        prev = None
        for x in xs:
            k = round(x * scale)
            repairs.append(abs(ordered(word(x)) - ordered(word(k / scale))))
            if prev is not None:
                diffs.append(abs(k - prev))
            prev = k
    return dict(places=places, abs_index_delta_p90=qsorted(sorted(diffs), .9),
                ulp_p90=qsorted(sorted(repairs), .9))


def phase_lag(parts, band):
    if not band:
        return 0
    lo, hi = band
    if lo == hi:
        return lo
    # Fixed candidate range. About 1024 calibration points per continuous segment.
    anchors = [(x, i) for _, x in parts for i in range(hi, len(x), max(1, (len(x) - hi) // 1024))]
    if not anchors:
        return 0
    return min(range(lo, hi + 1), key=lambda p: sum(abs(x[i] - x[i-p]) for x, i in anchors))


def fit_direction(parts):
    values = flat(parts)
    lo, hi = min(values), max(values)
    width = (hi - lo) / 32 if hi != lo else 1
    def cell(x, d):
        return min(31, max(0, int((x-lo) / width))), (d > 0) - (d < 0)
    changes = defaultdict(list)
    for _, xs in parts:
        for a, b, c in zip(xs, xs[1:], xs[2:]):
            changes[cell(b, b-a)].append(c-b)
    typical = {key: statistics.median(v) for key, v in changes.items()}
    return cell, typical


def prediction_errors(series):
    cell, typical = fit_direction(series.fit)
    center = statistics.median(flat(series.fit))
    lag = phase_lag(series.fit, series.lag_band)
    totals = Counter()
    directions = []
    n = 0
    for ts, xs in series.check:
        for i in range(max(lag, 2), len(xs)):
            a, b, x = xs[i-2:i+1]
            d = b-a
            correction = typical.get(cell(b, d), 0)
            totals["level"] += abs(x-center)
            totals["last"] += abs(x-b)
            totals["slope"] += abs(x-(b+d))
            if ts[i-1] == ts[i-2]:
                prediction = b
            else:
                prediction = b + d * (ts[i]-ts[i-1]) / (ts[i-1]-ts[i-2])
            totals["clock_slope"] += abs(x-prediction)
            if lag:
                totals["phase"] += abs(x-xs[i-lag])
            err = abs(x-(b+correction))
            directions.append(err)
            totals["direction"] += err
            n += 1
    return dict(rows=n, lag=lag, populated_cells=len(typical), mae={k: v/n for k, v in totals.items()},
                direction_p90=qsorted(sorted(directions), .9))


def counter_splits(parts):
    # Test the zero-total implication and the time-weighted midpoint on actual hourly Wh counts.
    midpoints = forced = tiles = falling = 0
    errors = []
    increments = []
    for ts, values in parts:
        xs = [round(x * 1000) for x in values]
        if any(word(k / 1000) != word(x) for k, x in zip(xs, values)):
            raise ValueError("Meter values did not round-trip as Wh")
        increments.extend(b-a for a, b in zip(xs, xs[1:]))
        for start in range(0, len(xs) - 1, 256):
            end = min(start + 256, len(xs) - 1)
            monotone = all(xs[i] >= xs[i-1] for i in range(start+1, end+1))
            tiles += 1
            falling += not monotone
            pending = [(start, end)]
            while pending:
                a, b = pending.pop()
                if b-a < 2:
                    continue
                m = (a+b)//2
                midpoints += 1
                forced += monotone and xs[a] == xs[b]
                p = xs[a] + (xs[b]-xs[a]) * (ts[m]-ts[a]) // (ts[b]-ts[a])
                errors.append(abs(xs[m]-p))
                pending.extend([(a, m), (m, b)])
    return dict(tiles=tiles, falling_tiles=falling, midpoints=midpoints, forced=forced,
                forced_pct=pct(forced, midpoints), distinct_increments=len(set(increments)),
                abs_mid_error_p90_Wh=qsorted(sorted(errors), .9))


def first_in_block(parts, size):
    return sum(len({word(x) for x in xs[start:start+size]})
               for _, xs in parts for start in range(0, len(xs), size))


def study(cache):
    result = []
    for series in load(cache):
        tr = flat(series.fit)
        row = dict(series=series.name, unit=series.unit, train_rows=len(tr), hold=summary(series.check),
                   prediction=prediction_errors(series))
        params = fit_lattice(tr)
        if params is not None:
            row["lattice"] = lattice_stats(params, series.check, tr)
        short = fit_lattice(tr[:512], smallest_resolved=True)
        if short is not None:
            row["prefix512_gap"] = lattice_stats(short, series.check, budget=True)
        if series.name.startswith(("bearing-", "plaid-")):
            row["prefix512"] = lattice_stats(fit_lattice(tr[:512]), series.check)
            n = row["hold"]["rows"]
            row["first_seen_pct"] = {str(g): pct(first_in_block(series.check, g), n) for g in (512, 4096)}
        if series.name.startswith("bearing-"):
            row["decimals"] = [decimal_control(series.check, p) for p in (3, 6, 12)]
        if series.name.startswith("residential"):
            row["counter"] = counter_splits(series.check)
        result.append(row)
        print(series.name, flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "qv-lite-public-column-data" / "feature-review-v1")
    parser.add_argument("--fetch", action="store_true", help="download any missing pinned source files")
    parser.add_argument("--out", type=Path, help="write the diagnostic measurements as JSON")
    args = parser.parse_args()
    verify_sources(args.cache, args.fetch)
    results = study(args.cache)
    if args.out:
        # One series per line keeps paired results together and makes reruns easy to diff.
        args.out.write_bytes(("[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, allow_nan=False) for r in results) + "\n]\n").encode())
    else:
        print(json.dumps(results, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
