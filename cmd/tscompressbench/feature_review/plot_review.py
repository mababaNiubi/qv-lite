"""Draw the review figure from the pinned readings and saved diagnostics (optional Matplotlib)."""

import argparse
import json
import tempfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from samples import HERE, bearing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "qv-lite-public-column-data" / "feature-review-v1")
    parser.add_argument("--out", type=Path, default=HERE / "calibration.png")
    args = parser.parse_args()
    results = {r["series"]: r for r in json.loads((HERE / "results.json").read_bytes())}
    values = bearing(args.cache, 99)[:96]
    plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": [
        "Microsoft YaHei", "Noto Sans CJK SC", "WenQuanYi Zen Hei", "DejaVu Sans"], "axes.unicode_minus": False})
    fig, (trace, bars) = plt.subplots(1, 2, figsize=(10.6, 3.55), layout="constrained")
    trace.plot(range(len(values)), values, color="#216686", linewidth=1.65)
    trace.set(title="振动读数在变化", xlabel="轴承记录 99，开始的 96 个采样点", ylabel="原始加速度读数")
    trace.grid(axis="y", alpha=.19)
    names = ["轴承 99", "轴承 107", "冰箱电压"]
    keys = ["bearing-97-to-99", "bearing-105-to-107", "plaid-6-V"]
    colors = ["#467b9d", "#286657", "#dac186", "#a14739"]
    counts = [results[k]["prefix512_gap"]["repair_counts"] for k in keys]
    left = [0.] * len(keys)
    for i, label in enumerate(["向下 1 步", "完全相同", "向上 1 步", "超过 1 步"]):
        widths = [100 * row[i] / sum(row) for row in counts]
        bars.barh(names, widths, left=left, color=colors[i], label=label, height=.55)
        for y, width in enumerate(widths):
            if width > 12:
                label_text = f"{width:.3f}%" if 99.9 < width < 100 else f"{width:.1f}%"
                bars.text(left[y] + width/2, y, label_text, ha="center", va="center",
                          color="#27332e" if i == 2 else "white", fontsize=9)
            left[y] += width
    bars.invert_yaxis()
    bars.set(title="按档号乘回去，离原值有多远？", xlabel="每 100 个留出读数", xlim=(0, 100))
    bars.legend(loc="upper center", bbox_to_anchor=(.5, -.19), ncol=2, fontsize=8, frameon=False)
    for axis in (trace, bars):
        axis.spines[["top", "right"]].set_visible(False)
        axis.title.set_fontweight("bold")
    fig.savefig(args.out, dpi=150, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    main()
