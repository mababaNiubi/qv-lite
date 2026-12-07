"""Estimate two lossless WAL value layouts by counting bytes in sampled PAN1 frames."""
import argparse
import json
import math
import random
import statistics
import struct
from pathlib import Path

ROWS = 512
VALUE = struct.Struct("<12xd")  # PAN1 stores time and series ID before the Float64.
F64 = struct.Struct("<d")
F32 = struct.Struct("<f")


def fits_float32(value):
    try:
        (widened,) = F32.unpack(F32.pack(value))
    except OverflowError:
        return False
    return F64.pack(widened) == F64.pack(value)


def decimal_bytes(value, scale):
    scaled = value * scale
    if not math.isfinite(scaled):
        return None
    fraction, integral = math.modf(scaled)
    word = int(integral) + int(fraction >= 0.5) - int(fraction <= -0.5)  # Go math.Round
    if not -(1 << 53) <= word < 1 << 53 or F64.pack(float(word) / scale) != F64.pack(value):
        return None
    zigzag = 2 * word if word >= 0 else -2 * word - 1
    return max(1, (zigzag.bit_length() + 6) // 7)


def gains(values):
    n = len(values)
    bitmap = 8 * ((n + 63) // 64)
    narrow = sum(fits_float32(v) for v in values)
    saved32 = 4 * n if narrow == n else max(0, 4 * narrow - bitmap)

    probes = [values[i] for i in (0, n // 3, 2 * n // 3, n - 1)]
    for places in range(8):
        scale = float(10**places)
        if all(decimal_bytes(v, scale) is not None for v in probes):
            lengths = [decimal_bytes(v, scale) for v in values]
            shorter = [size for size in lengths if size is not None and size < 8]
            if shorter:
                saved = 8 * len(shorter) - sum(shorter) - 1  # scale byte
                if len(shorter) < n:
                    saved -= bitmap
                return saved32, max(0, saved)
            break
    return saved32, 0


def estimate(path, strata, per_stratum):
    if strata < 1 or per_stratum < 2:
        raise ValueError("need at least one stratum and two samples per non-census stratum")
    rng = random.Random(20261207)
    modes = ("float32", "scaled")
    totals = dict.fromkeys(modes, 0.0)
    variances = dict.fromkeys(modes, 0.0)
    frames_with_savings = dict.fromkeys(modes, 0)
    sampled_frames = sampled_points = 0
    with path.open("rb") as source:
        magic, tags, rows = struct.unpack("<4sIQ", source.read(16))
        if magic != b"PAN1" or not 0 < tags <= rows:
            raise ValueError("invalid PAN1 header")
        for _ in range(tags):
            (length,) = struct.unpack("<H", source.read(2))
            source.seek(length, 1)
        start = source.tell()
        if start + rows * VALUE.size != path.stat().st_size:
            raise ValueError("PAN1 row count differs from file size")

        def count(index, n):
            nonlocal sampled_points, sampled_frames
            source.seek(start + index * ROWS * VALUE.size)
            data = source.read(n * VALUE.size)
            if len(data) != n * VALUE.size:
                raise ValueError("incomplete frame")
            result = gains([v for (v,) in VALUE.iter_unpack(data)])
            sampled_points += n
            sampled_frames += 1
            for mode, saved in zip(modes, result):
                frames_with_savings[mode] += int(saved > 0)
            return result

        full, tail = divmod(rows, ROWS)
        groups = min(full, strata)
        for group in range(groups):
            lo, hi = group * full // groups, (group + 1) * full // groups
            population = hi - lo
            take = min(population, per_stratum)
            samples = [count(i, ROWS) for i in rng.sample(range(lo, hi), take)]
            for mode, saved in zip(modes, zip(*samples)):
                totals[mode] += population * statistics.mean(saved)
                if take < population:
                    variances[mode] += population**2 * (1 - take / population) * statistics.variance(saved) / take
        if tail:
            for mode, saved in zip(modes, count(full, tail)):
                totals[mode] += saved

    return dict(panel=path.name, rows=rows, sampled_points=sampled_points, sampled_frames=sampled_frames,
                sampled_frames_with_savings=frames_with_savings, estimated_bytes_saved=totals,
                standard_error_bytes={k: math.sqrt(v) for k, v in variances.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("panel", type=Path)
    parser.add_argument("--strata", type=int, default=32)
    parser.add_argument("--per-stratum", type=int, default=4)
    args = parser.parse_args()
    print(json.dumps(estimate(args.panel, args.strata, args.per_stratum), indent=2))
