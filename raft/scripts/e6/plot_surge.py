#!/usr/bin/env python3
"""Draw the E6 surge figure used in the experiments report: answered and
failed-or-timed-out requests per second for Raft vs DynamoDB vs Aurora,
from the per-second loadgen time series of the surge run.

    python3 raft/scripts/e6/plot_surge.py raft/results/20261211-170107
    python3 raft/scripts/e6/plot_surge.py raft/results/20261211-170107 --dpi 400 --svg

Reads surge-{raft,dynamodb,aurora}-concentrated.ts.csv in the results
directory and writes fig-e6-surge.png (and .svg with --svg) next to them.
The report figure was drawn at the default 220 dpi."""
import argparse
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker as mticker  # noqa: E402

STORES = [
    ("raft", "Raft (ours)", "#257de0"),
    ("dynamodb", "DynamoDB", "#f47230"),
    ("aurora", "Aurora", "#00b894"),
]
SURGE_AT_S = 30   # 500 req/s for 30 s, then 30,000 req/s for 30 s
LAST_S = 59       # drop the partial final second


def load(d, store):
    path = os.path.join(d, f"surge-{store}-concentrated.ts.csv")
    with open(path, newline="") as f:
        rows = [r for r in csv.DictReader(f) if int(r["t_s"]) <= LAST_S]
    return ([int(r["t_s"]) for r in rows],
            [int(r["answered"]) for r in rows],
            [int(r["failed"]) for r in rows])


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("results_dir")
    ap.add_argument("-o", "--out", help="output PNG (default: <results_dir>/fig-e6-surge.png)")
    ap.add_argument("--dpi", type=int, default=220)
    ap.add_argument("--svg", action="store_true", help="also write a vector SVG")
    a = ap.parse_args()
    out = a.out or os.path.join(a.results_dir, "fig-e6-surge.png")

    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 9,
        "axes.edgecolor": "#b5b5b5", "axes.labelcolor": "#444",
        "xtick.color": "#666", "ytick.color": "#666",
        "axes.spines.top": False, "axes.spines.right": False,
    })
    fig, axs = plt.subplots(1, 2, figsize=(7.2, 2.6), sharey=True)
    data = {s: load(a.results_dir, s) for s, _, _ in STORES}
    panels = [(axs[0], 1, "Answered requests / s"),
              (axs[1], 2, "Failed or timed-out requests / s")]
    for ax, key, title in panels:
        for s, name, col in STORES:
            d = data[s]
            ax.plot(d[0], d[key], color=col, lw=2, solid_capstyle="round", label=name)
        ax.axvline(SURGE_AT_S, color="#999", lw=1, ls=(0, (3, 3)))
        ax.set_title(title, fontsize=9.5, loc="left", color="#222")
        ax.set_xlim(0, 60)
        ax.set_ylim(-500, 32000)
        ax.set_xticks([0, 15, 30, 45, 60])
        ax.set_xlabel("seconds")
        ax.grid(axis="y", color="#e6e6e6", lw=0.8)
        ax.set_axisbelow(True)
        ax.yaxis.set_major_formatter(
            mticker.FuncFormatter(lambda v, _: f"{int(v / 1000)}k" if v else "0"))
    axs[0].text(SURGE_AT_S - 1, 16000, "surge starts:\n500 → 30,000 req/s",
                fontsize=8, color="#666", ha="right", va="center")
    h, l = axs[0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", ncol=3, frameon=False, fontsize=8.5,
               bbox_to_anchor=(0.5, 1.0))
    fig.tight_layout(w_pad=2, rect=(0, 0, 1, 0.92))
    fig.savefig(out, dpi=a.dpi)
    print(out)
    if a.svg:
        svg = os.path.splitext(out)[0] + ".svg"
        fig.savefig(svg)
        print(svg)


if __name__ == "__main__":
    main()
