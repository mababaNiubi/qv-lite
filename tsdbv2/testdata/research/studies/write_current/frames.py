#!/usr/bin/env python3
"""Parse committed QVA1/QVP2 extents and report frame codecs and sizes."""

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


def analyze_file(path: Path) -> dict:
    data = path.read_bytes()
    off = 0
    out = {
        "path": str(path),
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
        "saving_lt_threshold": 0,
        "fast_eligible_frames": 0,
        "saving_min": None,
        "saving_median": None,
        "saving_max": None,
        "extent_sizes": [],
    }
    savings: list[float] = []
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
            if raw_len < 4 << 10:
                out["raw_lt_4k"] += 1
            if saving < 1 / 16:
                out["saving_lt_threshold"] += 1
            if raw_len >= 4 << 10 and saving < 1 / 16:
                out["fast_eligible_frames"] += 1
            if codec == 0:
                plain += 1
            elif codec == 1:
                zstd += 1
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
        out["extent_sizes"].append(body_len)
        off = body_end
    if savings:
        out["saving_min"] = round(min(savings), 6)
        out["saving_median"] = round(statistics.median(savings), 6)
        out["saving_max"] = round(max(savings), 6)
    return out


def analyze_db(db_dir: Path) -> dict:
    files = []
    for path in sorted(db_dir.rglob("*.qvp")):
        files.append(analyze_file(path))
    total = {
        "files": len(files),
        "file_bytes": sum(f["file_bytes"] for f in files),
        "extents": sum(f["extents"] for f in files),
        "rows": sum(f["rows"] for f in files),
        "frames": sum(f["frames"] for f in files),
        "plain_frames": sum(f["plain_frames"] for f in files),
        "zstd_frames": sum(f["zstd_frames"] for f in files),
        "raw_frame_bytes": sum(f["raw_frame_bytes"] for f in files),
        "stored_frame_bytes": sum(f["stored_frame_bytes"] for f in files),
        "frame_header_bytes": sum(f["frame_header_bytes"] for f in files),
        "raw_lt_4k": sum(f["raw_lt_4k"] for f in files),
        "saving_lt_threshold": sum(f["saving_lt_threshold"] for f in files),
        "fast_eligible_frames": sum(f["fast_eligible_frames"] for f in files),
    }
    savings = [v for f in files for v in (f["saving_min"], f["saving_median"], f["saving_max"]) if v is not None]
    if savings:
        # Per-file summaries are exact only for single-file DBs; min/max remain valid bounds.
        total["saving_min"] = min(f["saving_min"] for f in files if f["saving_min"] is not None)
        total["saving_max"] = max(f["saving_max"] for f in files if f["saving_max"] is not None)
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
