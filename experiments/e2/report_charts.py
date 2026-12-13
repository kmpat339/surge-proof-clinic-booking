"""Extra figures for the detailed E2 report (experiments/e2/report.md).

charts.py draws the one figure in the team's experiments report; this file draws the
report's other figures, with the same colors, markers and axis style, and never
touches e2-figure.png.

    python3 experiments/e2/report_charts.py      # writes e2-writes.png and e2-step.png in results/e2/figures

Reads only committed files: results/e2/summary.csv, metrics.csv, rush_rates.csv and
step-steps.csv (made by step_steps.py).
"""

import csv
import os
import statistics
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(__file__))  # so "import charts" finds charts.py next to this file
import charts  # noqa: E402  (shared colors, markers, slot counts and axis style)
import matplotlib.pyplot as plt  # noqa: E402  (charts.py already picked the file-only backend)

FIGURES = "results/e2/figures"
PARTITION_LIMIT = 1000  # DynamoDB: one partition takes about 1,000 write units per second


def read(path):
    """All rows of a CSV file as dicts."""
    with open(path) as f:
        return list(csv.DictReader(f))


def writes_per_second():
    """{(approach, servers, slots): median DynamoDB write units per second of the rush}, 200 patients.

    CloudWatch sums write units over the whole minutes around a run, and only that run
    writes in those minutes, so a run's write units divided by its rush length is its
    write rate. It slightly overstates the rush itself, since it also holds the
    confirms and the 1 s fade after the rush.
    """
    metrics = {r["run"]: r for r in read("results/e2/metrics.csv")}
    rush = {r["run"]: r for r in read("results/e2/rush_rates.csv")}
    groups = defaultdict(list)
    for r in read("results/e2/summary.csv"):
        if r["peak"] == "200":
            rate = float(metrics[r["run"]]["write_units"]) / float(rush[r["run"]]["rush_seconds"])
            groups[(r["approach"], int(r["servers"]), int(r["slots"]))].append(rate)
    return {k: statistics.median(v) for k, v in groups.items()}


def writes_figure():
    """Figure 2: how many writes each approach sends DynamoDB, against the partition limit."""
    w = writes_per_second()
    fig, ax = plt.subplots(figsize=(8.5, 5))
    fig.suptitle("E2: DynamoDB writes per second during the rush", fontsize=14, fontweight="bold", y=0.98)
    fig.text(0.5, 0.905, "median of 3 runs per point, 200 patients", ha="center", fontsize=10, color="#666666")

    # the limit first, so the data lines draw on top of it
    ax.axhline(PARTITION_LIMIT, color="#999999", linestyle=":", linewidth=1.5)
    ax.annotate("DynamoDB limit for one partition (~1,000 writes/s).\nAll slots share one partition key, clinic-1.",
                (1000, PARTITION_LIMIT), textcoords="offset points", xytext=(0, 26), ha="right",
                color="#191919", fontsize=9)  # right end: the only empty space above the line

    # conditional on 1 and 4 servers; naive and lock on 4 servers (on 1 server they sit on
    # the same near-zero line, and the report's table has their numbers)
    lines = [("conditional", 4, "--"), ("conditional", 1, "-"), ("naive", 4, "--"), ("lock", 4, "--")]
    for a, servers, ls in lines:
        ys = [w[(a, servers, s)] for s in charts.SLOTS]
        ax.plot(charts.SLOTS, ys, ls, color=charts.COLOR[a], marker=charts.MARKER[a], markersize=8, linewidth=2)

    # direct labels next to each line
    ax.annotate("conditional, 4 servers: flat at the limit\nfrom 1 to 100 slots, so DynamoDB throttles",
                (10, w[("conditional", 4, 10)]), textcoords="offset points", xytext=(0, -38), ha="center",
                color="#191919", fontsize=9)
    ax.annotate("conditional, 1 server: the 0.25 vCPU server\nis the bottleneck, so it stays under the limit",
                (10, w[("conditional", 1, 10)]), textcoords="offset points", xytext=(0, 12), ha="center",
                color="#191919", fontsize=9)
    ax.annotate("naive and lock, 4 servers: reject with a read,\nwrite only when the slot looks free",
                (10, w[("naive", 4, 10)]), textcoords="offset points", xytext=(0, 14), ha="center",
                color="#191919", fontsize=9)

    charts.style(ax, "", "DynamoDB writes per second")
    ax.set_ylim(0, 1400)  # headroom for the limit label

    # legend: approach (color + marker) and server count (line style)
    handles = [plt.Line2D([], [], color=charts.COLOR[a], marker=charts.MARKER[a], markersize=8, linewidth=2, label=a)
               for a in charts.APPROACHES]
    handles += [plt.Line2D([], [], color="#666666", linestyle="-", linewidth=2, label="1 server"),
                plt.Line2D([], [], color="#666666", linestyle="--", linewidth=2, label="4 servers")]
    fig.legend(handles=handles, loc="lower center", ncol=5, frameon=False, bbox_to_anchor=(0.5, -0.01))

    fig.tight_layout(rect=(0, 0.07, 1, 0.92))
    out = os.path.join(FIGURES, "e2-writes.png")
    fig.savefig(out, dpi=200)
    print(f"wrote {out}")


def step_figure():
    """Figure 3: the fine step test, 1 slot, 4 servers, conditional, one more patient a minute.

    Two panels with the same x-axis instead of one chart with two y-scales: requests/s on
    the left, p95 latency on the right. Requests are about 99% holds (MIX=1,99,1,0).
    """
    steps = [r for r in read("results/e2/step-steps.csv") if r["test"] == "plus1-1slot"]
    x = [int(r["patients"]) for r in steps]
    rps = [float(r["req_per_s"]) for r in steps]
    p95 = [float(r["p95_ms"]) for r in steps]
    err = {int(r["patients"]): float(r["error_pct"]) for r in steps}
    color = charts.COLOR["conditional"]

    fig, (left, right) = plt.subplots(1, 2, figsize=(12, 4.6))
    fig.suptitle("E2 step test: conditional writes on one slot, 4 servers", fontsize=14, fontweight="bold", y=0.99)
    fig.text(0.5, 0.905, "one more patient every minute, no think time. The test stops once errors pass 1% or p95 passes 500 ms",
             ha="center", fontsize=10, color="#666666")

    def shared(ax, title, ylabel):
        """Same x-axis on both panels: one tick per patient count."""
        ax.set_xticks(x)
        ax.set_xlabel("patients clicking at the same time")
        ax.set_ylabel(ylabel)
        ax.set_title(title, pad=10)
        ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)

    # left: throughput rises ~190 per patient, then flattens at the partition limit
    left.axhline(PARTITION_LIMIT, color="#999999", linestyle=":", linewidth=1.5)
    left.plot(x, rps, "-", color=color, marker=charts.MARKER["conditional"], markersize=8, linewidth=2)
    left.annotate("~190 more per patient", (3, rps[2]), textcoords="offset points", xytext=(10, -14),
                  color="#191919", fontsize=9)
    left.annotate("flat near 1,000 from 6 patients on:\nDynamoDB's limit for one partition", (6, rps[5]),
                  textcoords="offset points", xytext=(0, -42), ha="left", color="#191919", fontsize=9)
    shared(left, "requests per second (about 99% holds)", "requests / s")
    left.set_ylim(0, 1200)

    # right: p95 stays tiny; errors (throttled holds) appear at 8 and end the test at 10
    right.plot(x, p95, "-", color=color, marker=charts.MARKER["conditional"], markersize=8, linewidth=2)
    # errors (throttled holds) as one note in the empty upper left, not on the crowded points
    right.text(1, 46, "errors (throttled holds):\n"
               f"0% up to 6 patients, {err[7]:.2f}% at 7, {err[8]:.2f}% at 8,\n"
               f"{err[9]:.0f}% at 9, {err[10]:.2f}% at 10, which ended the test",
               va="top", color="#191919", fontsize=9)
    shared(right, "p95 latency (stays far under the 500 ms limit)", "p95 latency (ms)")
    right.set_ylim(0, 50)

    fig.tight_layout(rect=(0, 0, 1, 0.9))
    out = os.path.join(FIGURES, "e2-step.png")
    fig.savefig(out, dpi=200)
    print(f"wrote {out}")


if __name__ == "__main__":
    os.makedirs(FIGURES, exist_ok=True)
    writes_figure()
    step_figure()
