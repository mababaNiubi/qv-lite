"""Plot real held-out traces and the two voltage events described in the review."""

import argparse
import json
import struct
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from samples import HERE


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", type=Path, required=True)
    args = parser.parse_args()
    plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": [
        "Microsoft YaHei", "Noto Sans CJK SC", "WenQuanYi Zen Hei", "DejaVu Sans"], "axes.unicode_minus": False})
    fig, axes = plt.subplots(3, 2, figsize=(10.5, 7.4), layout="constrained")
    traces = [
        ("office-Occupancy", "办公室占用", "状态", 24, "q"),
        ("tide-8518750", "纽约潮位", "米", 24, "d"),
        ("active-power-summer", "住宅有功功率", "kW", 24, "d"),
        ("grid-frequency", "电网频率", "Hz", 2, "d"),
    ]
    for ax, (name, title, unit, hours, kind) in zip(axes.flat, traces):
        block = (args.export / (name + ".check.bin")).read_bytes()
        n, = struct.unpack_from("<I", block)
        ts, xs = zip(*struct.iter_unpack("<q"+kind, block[4:4+16*n]))
        sub = [(max(0,t-ts[0])/3.6e12, x) for t,x in zip(ts,xs) if t-ts[0] < hours*3.6e12]
        t,x = zip(*sub)
        if kind == "q":
            ax.step(t, x, where="post", linewidth=1.3, color="#196345")
            ax.set_yticks([0, 1], ["无人", "有人"])
            ax.set_ylim(-.12, 1.12)
        else:
            ax.plot(t, x, linewidth=.9, color="#206080")
        ax.set(title=title, ylabel=unit, xlabel="距留出窗口开始的小时数", xlim=(0, hours))
    profiles = json.loads((HERE/"temporal_profiles.json").read_bytes())
    source = next(r for r in profiles if r["name"] == "minute-voltage-summer")
    for ax, (key, title) in zip(axes[2], [("returned", "同一块电表，下降后回到原水平"),
                                           ("stayed", "同一块电表，下降后停在新水平")]):
        vals = source["check"]["examples"][key]["values"]
        ax.plot(range(-3,4), vals, color="#895038", marker="o", linewidth=1.6)
        ax.axvline(0, color="#a1978d", linestyle=":", linewidth=.9)
        ax.set(title=title, ylabel="V", xlabel="相对跳变时刻的分钟数", xticks=range(-3,4))
    for ax in axes.flat:
        ax.spines[["top","right"]].set_visible(False)
        ax.grid(axis="y", alpha=.17)
    fig.savefig(HERE/"temporal_behaviors.png", dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    main()
