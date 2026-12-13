"""The E2 figure for the experiments report: who gets the slot, and what it costs.

Left panel (correctness): extra winners per run vs. how many slots the crowd fought
over, one color per approach, solid = 1 server, dashed = 4 servers.
Right panel (cost): holds per second during the rush on 4 servers, with the share of
conditional holds DynamoDB throttled written next to its points.

Every point is the median of the 3 runs for that setting (200 patients).

    python3 experiments/e2/charts.py      # writes results/e2/figures/e2-figure.png

Reads only committed files: results/e2/summary.csv and results/e2/rush_rates.csv.
"""

import csv
import os
import statistics
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")  # draw to a file, no window
import matplotlib.pyplot as plt
import matplotlib.ticker
from matplotlib.lines import Line2D

SLOTS = [1, 10, 100, 1000]
APPROACHES = ["naive", "lock", "conditional"]
# validated categorical palette (dataviz skill), fixed order: blue, orange, aqua
COLOR = {"naive": "#257de0", "lock": "#f47230", "conditional": "#00b894"}
MARKER = {"naive": "o", "lock": "s", "conditional": "^"}  # second cue besides color
OUT = "results/e2/figures/e2-figure.png"


def medians():
    """{(approach, servers, slots): {"extra": .., "holds_s": .., "err": ..}} for 200 patients."""
    with open("results/e2/rush_rates.csv") as f:
        rush = {r["run"]: r for r in csv.DictReader(f)}
    groups = defaultdict(list)
    with open("results/e2/summary.csv") as f:
        for r in csv.DictReader(f):
            if r["peak"] == "200":
                groups[(r["approach"], int(r["servers"]), int(r["slots"]))].append(r)
    out = {}
    for key, runs in groups.items():
        out[key] = {
            "extra": statistics.median(int(r["extra_winners"]) for r in runs),
            "holds_s": statistics.median(float(rush[r["run"]]["rush_holds_per_s"]) for r in runs),
            "err": statistics.median(float(r["error_pct"]) for r in runs),
        }
    return out


def style(ax, title, ylabel):
    """Shared look: log x-axis with the 4 slot counts, light grid, no top/right frame."""
    ax.set_xscale("log")
    ax.set_xticks(SLOTS)
    ax.set_xticklabels([f"{s:,}" for s in SLOTS])
    ax.xaxis.set_minor_locator(matplotlib.ticker.NullLocator())  # only the 4 slot counts
    ax.set_xlabel("slots the 200 patients fought over")
    ax.set_ylabel(ylabel)
    ax.set_title(title, pad=14)  # room between the subtitle and the plot
    ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)


def main():
    m = medians()
    fig, (left, right) = plt.subplots(1, 2, figsize=(12, 4.8))
    fig.suptitle("E2: Correctness vs. throughput of three hold approaches", fontsize=14, fontweight="bold", y=0.99)
    fig.text(0.5, 0.915, "median of 3 runs per point, 200 patients", ha="center", fontsize=10, color="#666666")

    # left: correctness. 0 = every slot went to exactly one patient
    for a in APPROACHES:
        for servers, ls in ((1, "-"), (4, "--")):
            ys = [m[(a, servers, s)]["extra"] for s in SLOTS]
            left.plot(SLOTS, ys, ls, color=COLOR[a], marker=MARKER[a], markersize=8, linewidth=2)
    style(left, "correctness: patients wrongly told they got the slot", "extra winners per run")
    # direct labels on the lines that rise, and one for the lines sitting on 0
    left.annotate("naive, 1 server", (10, m[("naive", 1, 10)]["extra"]), textcoords="offset points",
                  xytext=(6, 6), color="#191919", fontsize=9)
    left.annotate("naive, 4 servers", (100, m[("naive", 4, 100)]["extra"]), textcoords="offset points",
                  xytext=(6, 6), color="#191919", fontsize=9)
    left.annotate("lock, 4 servers", (10, m[("lock", 4, 10)]["extra"]), textcoords="offset points",
                  xytext=(8, -4), color="#191919", fontsize=9)
    # below the 0 line, where nothing else is drawn
    left.annotate("0 = correct. lock (1 server) and conditional (1 and 4 servers)\nall stay here, drawn on top of each other",
                  (1, 0), textcoords="offset points", xytext=(0, -28), color="#191919", fontsize=9)
    left.set_ylim(bottom=-22)
    left.set_yticks(range(0, 101, 20))  # no tick below 0: a count can't be negative

    # right: cost on 4 servers, holds per second during the 10 s rush
    for a in APPROACHES:
        ys = [m[(a, 4, s)]["holds_s"] for s in SLOTS]
        right.plot(SLOTS, ys, "--", color=COLOR[a], marker=MARKER[a], markersize=8, linewidth=2)
    style(right, "cost on 4 servers: holds per second during the rush", "holds / s")
    for s in SLOTS[:3]:  # conditional's throttled share where DynamoDB refused writes
        err = m[("conditional", 4, s)]["err"]
        right.annotate(f"{err:.0f}% throttled", (s, m[("conditional", 4, s)]["holds_s"]), textcoords="offset points",
                       xytext=(0, -18), ha="center" if s < 100 else "right", color="#191919", fontsize=8)
    right.annotate("conditional caps at ~1,000 holds/s: every attempt is a\nwrite, even a rejected one (DynamoDB's per-partition write\nlimit). naive and lock reject with a read, so no throttling.",
                   (1, 380), color="#191919", fontsize=9)
    right.set_ylim(bottom=0)

    # one legend for both panels: approach (color + marker) and server count (line style)
    handles = [Line2D([], [], color=COLOR[a], marker=MARKER[a], markersize=8, linewidth=2, label=a) for a in APPROACHES]
    handles += [Line2D([], [], color="#666666", linestyle="-", linewidth=2, label="1 server"),
                Line2D([], [], color="#666666", linestyle="--", linewidth=2, label="4 servers")]
    fig.legend(handles=handles, loc="lower center", ncol=5, frameon=False, bbox_to_anchor=(0.5, -0.02))

    fig.tight_layout(rect=(0, 0.06, 1, 0.935))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    fig.savefig(OUT, dpi=200)
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
