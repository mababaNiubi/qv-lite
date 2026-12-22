#!/usr/bin/env python3
"""Parse committed QVA1/QVP2 extents: frame codecs, raw/stored bytes and saving buckets.

Extended from studies/write_current/frames.py for the zstd threshold study:
records exact per-frame savings (so min/median/max and threshold counts are
exact across all files) and separates the first frame of each extent (encoded
with the default level unless raw < 4 KiB) from subsequent frames.
"""

from __future__ import annotations

import argparse
import json
import statistics
import struct
from pathlib import Path

QVA1 = b"QVA1"
QVP2 = b"QVP2"
QVA_HEADER = 32
QVP_HEADER = 80
FRAME_HEADER = 13

THRESHOLDS = ((16, "saving_lt_1_16", "fast_eligible_1_16"),
              (8, "saving_lt_1_8", "fast_eligible_1_8"),
              (4, "saving_lt_1_4", "fast_eligible_1_4"))


def percentile(sorted_values: list[float], p: float) -> float | None:
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = (len(sorted_values) - 1) * p
    lo = int(pos)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = pos - lo
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac


def saving_stats(values: list[float]) -> dict:
    if not values:
        return {"n": 0, "min": None, "p10": None, "median": None, "p90": None, "max": None}
    s = sorted(values)
    return {
        "n": len(s),
        "min": round(s[0], 6),
        "p10": round(percentile(s, 0.10), 6),
        "median": round(statistics.median(s), 6),
        "p90": round(percentile(s, 0.90), 6),
        "max": round(s[-1], 6),
    }


def analyze_file(path: Path, rel: str) -> dict:
    data = path.read_bytes()
    off = 0
    savings: list[float] = []
    first_savings: list[float] = []
    nonfirst_savings: list[float] = []
    out = {
        "path": rel,
        "file_bytes": len(data),
        "extents": 0,
        "rows": 0,
        "frames": 0,
        "plain_frames": 0,
        "zstd_frames": 0,
        "raw_frame_bytes": 0,
        "stored_frame_bytes": 0,
        "frame_header_bytes": 0,
        "raw_lt_4k": 0,
        "saving_lt_1_16": 0,
        "saving_lt_1_8": 0,
        "saving_lt_1_4": 0,
        "fast_eligible_1_16": 0,
        "fast_eligible_1_8": 0,
        "fast_eligible_1_4": 0,
        "first_frames": 0,
        "first_plain_frames": 0,
        "first_zstd_frames": 0,
        "first_raw_bytes": 0,
        "first_stored_bytes": 0,
        "savings": savings,
        "first_savings": first_savings,
        "nonfirst_savings": nonfirst_savings,
    }
    while off < len(data):
        if data[off : off + 4] != QVA1:
            raise ValueError(f"{path}: offset {off} is not QVA1")
        if off + QVA_HEADER > len(data):
            raise ValueError(f"{path}: truncated QVA1 header at {off}")
        body_len = struct.unpack_from("<Q", data, off + 4)[0]
        body_start = off + QVA_HEADER
        body_end = body_start + body_len
        if body_end > len(data):
            raise ValueError(f"{path}: extent at {off} overruns file ({body_end} > {len(data)})")
        body = data[body_start:body_end]
        if body[:4] != QVP2:
            raise ValueError(f"{path}: extent at {off} is not QVP2")
        if body[4] != 8:
            raise ValueError(f"{path}: unsupported QVP version {body[4]}")
        rows = struct.unpack_from("<Q", body, 24)[0]
        dir_off = struct.unpack_from("<Q", body, 56)[0]
        frame_count = struct.unpack_from("<I", body, 68)[0]
        pos = QVP_HEADER
        raw_total = stored_total = 0
        plain = zstd = 0
        for i in range(frame_count):
            if pos + FRAME_HEADER > dir_off:
                raise ValueError(f"{path}: frame {i} header past directory")
            raw_len, comp_len, _crc = struct.unpack_from("<III", body, pos)
            codec = body[pos + 12]
            pos += FRAME_HEADER + comp_len
            if pos > dir_off:
                raise ValueError(f"{path}: frame {i} payload past directory")
            raw_total += raw_len
            stored_total += comp_len
            saving = 1.0 - comp_len / raw_len if raw_len else 1.0
            savings.append(saving)
            first = i == 0
            if first:
                first_savings.append(saving)
                out["first_frames"] += 1
                out["first_raw_bytes"] += raw_len
                out["first_stored_bytes"] += comp_len
            else:
                nonfirst_savings.append(saving)
            if raw_len < 4 << 10:
                out["raw_lt_4k"] += 1
            for denom, key, eligible_key in THRESHOLDS:
                if saving < 1.0 / denom:
                    out[key] += 1
                    if raw_len >= 4 << 10:
                        out[eligible_key] += 1
            if codec == 0:
                plain += 1
                if first:
                    out["first_plain_frames"] += 1
            elif codec == 1:
                zstd += 1
                if first:
                    out["first_zstd_frames"] += 1
            else:
                raise ValueError(f"{path}: frame {i} unknown codec {codec}")
        if pos != dir_off:
            raise ValueError(f"{path}: frames end at {pos}, directory at {dir_off}")
        out["extents"] += 1
        out["rows"] += rows
        out["frames"] += frame_count
        out["plain_frames"] += plain
        out["zstd_frames"] += zstd
        out["raw_frame_bytes"] += raw_total
        out["stored_frame_bytes"] += stored_total
        out["frame_header_bytes"] += frame_count * FRAME_HEADER
        off = body_end
    out["savings"] = [round(v, 6) for v in savings]
    out["first_savings"] = [round(v, 6) for v in first_savings]
    out["nonfirst_savings"] = [round(v, 6) for v in nonfirst_savings]
    out["saving_stats"] = saving_stats(savings)
    out["first_saving_stats"] = saving_stats(first_savings)
    return out


def analyze_db(db_dir: Path) -> dict:
    files = []
    for path in sorted(db_dir.rglob("*.qvp")):
        files.append(analyze_file(path, path.relative_to(db_dir).as_posix()))
    sum_keys = [
        "file_bytes", "extents", "rows", "frames", "plain_frames", "zstd_frames",
        "raw_frame_bytes", "stored_frame_bytes", "frame_header_bytes", "raw_lt_4k",
        "saving_lt_1_16", "saving_lt_1_8", "saving_lt_1_4",
        "fast_eligible_1_16", "fast_eligible_1_8", "fast_eligible_1_4",
        "first_frames", "first_plain_frames", "first_zstd_frames",
        "first_raw_bytes", "first_stored_bytes",
    ]
    total: dict = {"files": len(files)}
    for key in sum_keys:
        total[key] = sum(f[key] for f in files)
    all_savings = [v for f in files for v in f["savings"]]
    all_first = [v for f in files for v in f["first_savings"]]
    nonfirst_savings = [v for f in files for v in f["nonfirst_savings"]]
    total["saving_stats"] = saving_stats(all_savings)
    total["first_saving_stats"] = saving_stats(all_first)
    total["nonfirst_saving_stats"] = saving_stats(nonfirst_savings)
    total["nonfirst_frames"] = total["frames"] - total["first_frames"]
    total["nonfirst_plain_frames"] = total["plain_frames"] - total["first_plain_frames"]
    total["nonfirst_zstd_frames"] = total["zstd_frames"] - total["first_zstd_frames"]
    total["nonfirst_raw_bytes"] = total["raw_frame_bytes"] - total["first_raw_bytes"]
    total["nonfirst_stored_bytes"] = total["stored_frame_bytes"] - total["first_stored_bytes"]
    if total["raw_frame_bytes"]:
        total["stored_over_raw"] = total["stored_frame_bytes"] / total["raw_frame_bytes"]
    if total["rows"]:
        total["file_bytes_per_row"] = total["file_bytes"] / total["rows"]
        total["stored_payload_per_row"] = total["stored_frame_bytes"] / total["rows"]
    return {"total": total, "files": files}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", type=Path)
    parser.add_argument("-o", "--out", type=Path)
    args = parser.parse_args()
    result = analyze_db(args.db)
    text = json.dumps(result, indent=2, ensure_ascii=False) + "\n"
    if args.out:
        args.out.write_text(text, encoding="utf-8")
    else:
        print(text, end="")


if __name__ == "__main__":
    main()
