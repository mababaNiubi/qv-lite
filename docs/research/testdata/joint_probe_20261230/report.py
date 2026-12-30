"""Summarize raw joint-probe JSON. Run from the repository root."""
import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
NAMES = ["production", "auto", "raw", "planes", "xor-row", "xor-widths"]


def adaptive(frames, variants, chosen):
    """Simulate partWriter's previous-frame fast-level rule."""
    fast = False
    total = 0
    counts = {}
    for f in frames:
        candidates = []
        for ci in chosen:
            if not f["valid"][ci]:
                continue
            compressed = f["fast_comp"][ci] if fast else f["default_comp"][ci]
            candidates.append((13 + min(f["raw"][ci], compressed), ci, compressed))
        stored, ci, compressed = min(candidates, key=lambda x: (x[0], x[1]))
        total += stored
        counts[ci] = counts.get(ci, 0) + 1
        fast = f["raw"][ci] >= 4096 and f["raw"][ci] - compressed < f["raw"][ci] // 16
    return total, counts


def pct(new, base):
    return None if base == 0 else (new - base) / base * 100


def main():
    out = {}
    for path in sorted(RESULTS.glob("*.json")):
        if path.name.startswith("optdecode"):
            continue
        d = json.loads(path.read_text(encoding="utf-8"))
        frames = d["frame_results"]
        variants = d["variants"]
        prod_default = sum(f["default_stored"][0] for f in frames)
        prod_fast = sum(f["fast_stored"][0] for f in frames)
        prod_adaptive, _ = adaptive(frames, variants, [0])
        oracle6 = sum(min(f["default_stored"][i] for i in range(6) if f["valid"][i]) for f in frames)
        i10 = variants.index("prod-or-planes-10pct")
        default_pre = sum(f["default_stored"][i10] for f in frames)
        default_guard = sum(min(f["default_stored"][0], f["default_stored"][i10]) for f in frames)
        alt_adaptive, alt_counts = adaptive(frames, variants, [0, i10])
        counts = {
            "adverse": 0, "hidden_bigger": 0, "hidden_same": 0, "wins": {}
        }
        for f in frames:
            for ci in range(1, 6):
                if not f["valid"][ci]:
                    continue
                b = f["default_stored"][0]
                if f["raw"][ci] < f["raw"][0] and f["default_stored"][ci] > b:
                    counts["adverse"] += 1
                if f["raw"][ci] > f["raw"][0] and f["default_stored"][ci] < b:
                    counts["hidden_bigger"] += 1
                if f["raw"][ci] == f["raw"][0] and f["default_stored"][ci] < b:
                    counts["hidden_same"] += 1
                if f["default_stored"][ci] < b:
                    k = variants[ci]
                    counts["wins"][k] = counts["wins"].get(k, 0) + 1
        dictionaries = d.get("dictionaries") or []
        dbest = max(dictionaries, key=lambda x: x["net_saving"]) if dictionaries else None
        join = d["joins"][0]
        strips = {str(x["cap_raw"]): x for x in d["strips"]}
        key = path.stem
        out[key] = {
            "input": d["input"], "mode": d["mode"], "rows": d["selected_rows"],
            "series": d["series"], "groups": d["groups"], "frames": d["frames"],
            "validation_rows": d["validation_rows"],
            "production_default": prod_default, "production_fast": prod_fast,
            "production_adaptive": prod_adaptive,
            "oracle6_default": oracle6, "oracle6_vs_prod_default_pct": pct(oracle6, prod_default),
            "p10_default_pre_guard": default_pre,
            "p10_default_pre_guard_pct": pct(default_pre, prod_default),
            "p10_default_guard": default_guard, "p10_default_guard_pct": pct(default_guard, prod_default),
            "p10_adaptive_guard": alt_adaptive, "p10_adaptive_guard_pct": pct(alt_adaptive, prod_adaptive),
            "p10_selected_groups": d["selected_groups"].get("prod-or-planes-10pct"),
            "p10_chosen_frames_adaptive": alt_counts.get(i10, 0),
            "ordering_counts": counts,
            "dictionary_best": dbest,
            "dictionary_any_positive_net": any(x["net_saving"] > 0 for x in dictionaries),
            "join_pct": pct(join["joined_stored"], join["independent_stored"]),
            "join_saved": join["saved"], "join_chunks": join["chunks"],
            "strip_pct": {
                cap: pct(x["split_stored"], x["independent_stored"]) for cap, x in strips.items()
            },
            "strip_whole_pct": {
                cap: pct(x["whole_stored"], x["independent_stored"]) for cap, x in strips.items()
            },
            "decode_bench": d.get("decode_bench"),
        }
    (HERE / "summary.json").write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    lines = [
        "# 联合探针自动汇总",
        "",
        "由 `report.py` 从本目录 `results/*.json` 生成；未把 `optdecode_*` 优化解码副本重复计入。百分比为负表示变小/变快。`p10` 指生产原件先分区，再对满足字节容差的组换用已有 `wordPlanes`，最后用完整帧的默认档严格较小才采用；自适应列为逐帧按同套生产快速档规则模拟。",
        "",
        "## 完整帧选型的固定默认档上界",
        "",
        "|输入/形态|行数|帧|生产默认档|生产自适应|六类候选逐帧最优|相对生产默认|p10 保护后/默认档|相对默认档|p10 保护后/自适应|相对自适应|选中组|",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, x in out.items():
        lines.append(
            f"|{key}|{x['rows']}|{x['frames']}|{x['production_default']}|{x['production_adaptive']}|"
            f"{x['oracle6_default']}|{x['oracle6_vs_prod_default_pct']:.3f}%|"
            f"{x['p10_default_guard']}|{x['p10_default_guard_pct']:.3f}%|"
            f"{x['p10_adaptive_guard']}|{x['p10_adaptive_guard_pct']:.3f}%|{x['p10_selected_groups']}|"
        )
    lines += [
        "",
        "## 候选独立尝试与长度容差（固定默认档）",
        "",
        "|输入/形态|A 原样字变化|P 原样字节面变化|X 行 XOR 变化|XW 带宽度 XOR 变化|一阶段更短而整帧更长帧数|p10 未保护变化|",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for path in sorted(RESULTS.glob("*.json")):
        if path.name.startswith("optdecode"):
            continue
        d = json.loads(path.read_text(encoding="utf-8"))
        fs, vs = d["frame_results"], d["variants"]
        base = sum(f["default_stored"][0] for f in fs)
        def delta(name, stored_key):
            i = vs.index(name)
            valid = [f for f in fs if f["valid"][i]]
            if len(valid) != len(fs):
                return f"不可写 {len(valid)}/{len(fs)}"
            return f"{pct(sum(f[stored_key][i] for f in fs), base):+.3f}%"
        pre = out[path.stem]["p10_default_pre_guard_pct"]
        lines.append(
            f"|{path.stem}|{delta('raw','default_stored')}|{delta('planes','default_stored')}|"
            f"{delta('xor-row','default_stored')}|{delta('xor-widths','default_stored')}|"
            f"{out[path.stem]['ordering_counts']['adverse']}/{len(fs)}|{pre:+.3f}%|"
        )
    lines += [
        "",
        "## 跨帧独立压缩与分带",
        "",
        "整帧合段以最多约 1 MiB 原始正文为独立压缩单元；分带为每段把组头与 run 表、共用时间区、QVC 值区分别独立压缩并各自计 13 B 帧头，没有计新格式还会需要的 strip 目录。`拆帧` 是每个原帧单独分带；其余列是在该原始正文预算下把连续帧归段。",
        "",
        "|输入/形态|整帧合段变化%|拆帧分带变化%|64 KiB 分带变化%|256 KiB 分带变化%|1 MiB 分带变化%|1 MiB 整段变化%|",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for key, x in out.items():
        sp, wh = x["strip_pct"], x["strip_whole_pct"]
        def s(v):
            return "—" if v is None else f"{v:+.3f}%"
        lines.append(
            f"|{key}|{s(x['join_pct'])}|{s(sp['0'])}|{s(sp['65536'])}|{s(sp['262144'])}|"
            f"{s(sp['1048576'])}|{s(wh['1048576'])}|"
        )
    lines += [
        "",
        "## 留出帧静态 Zstd 字典",
        "",
        "前 60% 帧训练、其余 40% 帧留出。`净` 扣实际返回的整个字典一次，正值才在留出段回本；负的 `毛` 表示字典还让压缩载荷更大。每个尺寸/取样方式均单独编码并全部解码核对，失败数为 0。完整 168 组见原始 JSON。",
        "",
        "|输入/形态|最佳方式/尺寸 KiB|实际字典 B|毛省 B|毛省%|净省 B|净%|留出帧|",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for key, x in out.items():
        b = x["dictionary_best"]
        if b is None:
            continue
        gross = b["baseline_stored"] - b["dict_stored"]
        lines.append(
            f"|{key}|{b['history']}/{b['requested_bytes']//1024}|{b['actual_dictionary_bytes']}|"
            f"{gross}|{gross/b['baseline_stored']*100:+.3f}%|{b['net_saving']}|"
            f"{b['net_ratio_million']/10000:+.3f}%|{b['test_frames']}|"
        )
    lines += [
        "",
        "## 帧级读取 CPU 微测",
        "",
        "`DecodeFrame` 包含载荷还原和 CRC32C；`DecodeColumns` 解该帧的全部组、全部列到内存，不含磁盘 I/O。以下为一次同进程交替五轮，单位为纳秒总计；重复稳定性见单独解码记录。",
        "",
        "|输入/形态|原件线长 B|候选线长 B|原件还原 ms|候选还原 ms|原件列 ms|候选列 ms|核验帧次|",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, x in out.items():
        b = x.get("decode_bench")
        if b is None:
            continue
        lines.append(
            f"|{key}|{b['base_wire_bytes']}|{b['alt_wire_bytes']}|{b['base_restore_ns']/1e6:.2f}|"
            f"{b['alt_restore_ns']/1e6:.2f}|{b['base_columns_ns']/1e6:.2f}|{b['alt_columns_ns']/1e6:.2f}|"
            f"{b['verified_frame_decodes']}|"
        )
    lines += [
        "",
        "## 重复的噪声帧解码 A/B（优化解码 overlay 前）",
        "",
        "同一噪声 merge 输入，原件解码与一份仅在研究构建中用 overlay 替换 8 字节平面 gather 的解码。按 `base,opt,opt,base,base,opt` 交替启动六个独立进程；每次进程内五轮、每轮反序计划。下表为三次中位数和范围。线长在两组输出中不变：原件 16,538,113 B，应用候选后 14,737,691 B。",
        "",
        "|解码器|还原中位 ms|还原范围 ms|还原比值|整列中位 ms|整列范围 ms|整列比值|",
        "|---|---:|---|---:|---:|---|---:|",
    ]
    for kind in ("base", "opt"):
        vals = []
        for p in (RESULTS / "decode").glob(f"noise_merge_{kind}_*.json"):
            b = json.loads(p.read_text(encoding="utf-8"))["decode_bench"]
            vals.append((
                b["base_restore_ns"] / 1e6, b["alt_restore_ns"] / 1e6,
                b["alt_restore_ns"] / b["base_restore_ns"],
                b["base_columns_ns"] / 1e6, b["alt_columns_ns"] / 1e6,
                b["alt_columns_ns"] / b["base_columns_ns"],
            ))
        med = [statistics.median(v[j] for v in vals) for j in range(6)]
        lines.append(
            f"|{'原始平面解码' if kind=='base' else 'gather 原型'}|{med[0]:.2f}|"
            f"{min(v[0] for v in vals):.2f}–{max(v[0] for v in vals):.2f}|{med[2]:.2f}×|"
            f"{med[3]:.2f}|{min(v[3] for v in vals):.2f}–{max(v[3] for v in vals):.2f}|{med[5]:.2f}×|"
        )
    (HERE / "tables.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
