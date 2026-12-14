"""E1 scale-out: how booking throughput grows from 1 -> 2 -> 4 -> 8 booking tasks.

Reads the E1 load-test runs in results/local/ and writes the numbers and charts for the
report to results/e1/. Run it from the repo root:

    python3 experiments/e1-aws/e1_analysis.py

Each run is a step-shape test (locust --shape step) named E1-<N>tasks-<spread|conc>, e.g.
results/local/E1-4tasks-spread-20261212T150000Z/ (infra/RUNBOOK commands). For every task
count and workload it takes the 3 runs and reports the MEDIAN run (proposal §5.4):

- max sustainable throughput: the best step whose p95 <= 500 ms and errors <= 1%
  (summary.json, written by the step shape)
- confirmed bookings/s at that step (from the history log)
- p50/p95/p99 and error rate at that step
- scaling efficiency = throughput with N tasks / (N x throughput with 1 task); 100% = linear
- correctness from src/check, if check.json is in the run folder (run
  `go run ./src/check -table clinic-slots <run folder>` before the next seed)

Outputs (results/e1/):
  e1_runs.csv       one row per run
  e1_summary.csv    the median run per task count and workload, with scaling efficiency
  e1_summary.md     the same as a table for the report
  e1_fig1_throughput.png   max sustainable throughput vs tasks, with the ideal linear line
  e1_fig2_efficiency.png   scaling efficiency vs tasks
  e1_fig3_latency.png      p95 per step vs throughput, one line per task count (spread)
"""

import argparse
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

TASKS = [1, 2, 4, 8]
WORKLOADS = {"spread": ("spread (many clinics)", "cornflowerblue"),
             "conc": ("concentrated (one clinic)", "orange")}
RUN_NAME = re.compile(r"^E1-(\d+)tasks-(spread|conc)-(\d{8}T\d{6}Z)$")


def utc_to_ns(text):
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1e9)


def step_seconds(run_json):
    """STEP_SECONDS from the run's settings (the step shape's default is 60)."""
    for kv in run_json.get("env", []):
        if kv.startswith("STEP_SECONDS="):
            return int(kv.split("=", 1)[1])
    return 60


def confirmed_per_step(folder, steps, seconds):
    """Confirmed bookings/s in each step's window, from the history log.

    Only "confirm ... ok" lines matter, so lines are filtered as text before parsing:
    E1 runs write millions of lines.
    """
    windows = [(s["step"], utc_to_ns(s["utc"]) - seconds * 10**9, utc_to_ns(s["utc"])) for s in steps]
    counts = {w[0]: 0 for w in windows}
    for path in (folder / "history").glob("*.jsonl"):
        with open(path) as f:
            for line in f:
                # cheap text test first (works with or without spaces in the JSON), then parse
                if "confirm" not in line:
                    continue
                o = json.loads(line)
                if o.get("op") != "confirm" or o.get("outcome") != "ok":
                    continue
                end = o["end"]
                for step, lo, hi in windows:
                    if lo <= end < hi:
                        counts[step] += 1
                        break
    return {step: n / seconds for step, n in counts.items()}


def read_run(folder):
    m = RUN_NAME.match(folder.name)
    if not m:
        return None
    tasks, workload, started = int(m.group(1)), m.group(2), m.group(3)
    summary_path = folder / "summary.json"
    if not summary_path.exists():
        print(f"skip {folder.name}: no summary.json (not a step-shape run, or it didn't finish)")
        return None
    summary = json.loads(summary_path.read_text())
    run_json = json.loads((folder / "run.json").read_text()) if (folder / "run.json").exists() else {}
    best = summary.get("max_sustainable")
    steps = summary.get("steps", [])
    row = {"run": folder.name, "tasks": tasks, "workload": workload, "started": started,
           "stopped_by_slo": summary.get("stopped_by_slo"), "steps": len(steps)}
    if best:
        bookings = confirmed_per_step(folder, [best], step_seconds(run_json))
        row.update({"max_rps": best["rps"], "users_at_max": best["users"], "p50_ms": best["p50_ms"],
                    "p95_ms": best["p95_ms"], "p99_ms": best["p99_ms"], "error_pct": best["error_pct"],
                    "bookings_per_s": round(bookings.get(best["step"], 0.0), 1)})
    else:
        row.update({"max_rps": 0.0})  # not even the first step met the SLO
    check = folder / "check.json"
    if check.exists():
        c = json.loads(check.read_text())
        row.update({"double_booked_slots": c.get("double_booked_slots"),
                    "lost_bookings": len(c.get("lost_bookings") or []) if c.get("table_checked") else None})
    return row, [{"run": folder.name, "tasks": tasks, "workload": workload, **s} for s in steps]


def median_run(group):
    """The run with the median max throughput (with 3 runs: the middle one)."""
    g = group.sort_values("max_rps").reset_index(drop=True)
    return g.iloc[(len(g) - 1) // 2]


def summarize(runs):
    rows = []
    for (workload, tasks), group in runs.groupby(["workload", "tasks"]):
        m = median_run(group).to_dict()
        m["runs"] = len(group)
        m["max_rps_min"], m["max_rps_max"] = group["max_rps"].min(), group["max_rps"].max()
        rows.append(m)
    s = pd.DataFrame(rows).sort_values(["workload", "tasks"])
    # scaling efficiency against the same workload's 1-task median
    base = s[s["tasks"] == 1].set_index("workload")["max_rps"]
    s["efficiency_pct"] = s.apply(
        lambda r: round(100 * r["max_rps"] / (r["tasks"] * base[r["workload"]]), 1)
        if r["workload"] in base and base[r["workload"]] > 0 else None, axis=1)
    s["speedup"] = s.apply(
        lambda r: round(r["max_rps"] / base[r["workload"]], 2) if r["workload"] in base and base[r["workload"]] > 0 else None,
        axis=1)
    return s


def style(ax):
    ax.grid(axis="y", color="whitesmoke", linewidth=0.8)
    ax.spines[["top", "right"]].set_visible(False)


def plot_throughput(s, out):
    fig, ax = plt.subplots(figsize=(10, 4))  # wide and short, so it takes little height in the report
    for workload, (label, color) in WORKLOADS.items():
        w = s[s["workload"] == workload]
        if w.empty:
            continue
        ax.plot(w["tasks"], w["max_rps"], marker="o", linewidth=2, color=color, label=label)
        # spread between the 3 runs
        ax.fill_between(w["tasks"], w["max_rps_min"], w["max_rps_max"], color=color, alpha=0.15, linewidth=0)
        one = w[w["tasks"] == 1]["max_rps"]
        if not one.empty:
            ax.plot(TASKS, [one.iloc[0] * t for t in TASKS], linestyle=":", color=color, linewidth=1,
                    label=f"ideal linear ({workload})")
    ax.set_xscale("log", base=2)
    ax.set_xticks(TASKS, [str(t) for t in TASKS])
    ax.set_xlabel("booking tasks (0.25 vCPU each)")
    ax.set_ylabel("max sustainable req/s\n(p95 ≤ 500 ms, errors ≤ 1%)")
    ax.set_title("e1: throughput vs booking tasks (median of 3 runs; band = min–max)")
    style(ax)
    ax.legend(frameon=False, ncol=2)
    fig.tight_layout()
    fig.savefig(out / "e1_fig1_throughput.png", dpi=200)


def plot_efficiency(s, out):
    fig, ax = plt.subplots(figsize=(8, 5))
    for workload, (label, color) in WORKLOADS.items():
        w = s[(s["workload"] == workload) & s["efficiency_pct"].notna()]
        if not w.empty:
            ax.plot(w["tasks"], w["efficiency_pct"], marker="o", linewidth=2, color=color, label=label)
    ax.axhline(100, color="grey", linestyle=":", linewidth=1)
    ax.set_xscale("log", base=2)
    ax.set_xticks(TASKS, [str(t) for t in TASKS])
    ax.set_xlabel("booking tasks")
    ax.set_ylabel("scaling efficiency (%) = throughput(N) / (N × throughput(1))")
    ax.set_ylim(0, max(110, (s["efficiency_pct"].max() or 0) + 10))
    ax.set_title("e1: scaling efficiency (100% = perfectly linear)")
    style(ax)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(out / "e1_fig2_efficiency.png", dpi=200)


def plot_latency(steps, s, out):
    """p95 per step against throughput for the median spread run of each task count."""
    fig, ax = plt.subplots(figsize=(8, 5.5))
    colors = plt.get_cmap("viridis")
    medians = s[s["workload"] == "spread"]
    for i, (_, m) in enumerate(medians.iterrows()):
        st = steps[steps["run"] == m["run"]].sort_values("step")
        if st.empty:
            continue
        ax.plot(st["rps"], st["p95_ms"], marker="o", linewidth=1.8, color=colors(i / max(1, len(medians) - 1)),
                label=f"{int(m['tasks'])} task{'s' if m['tasks'] > 1 else ''}")
    ax.axhline(500, color="red", linestyle="--", linewidth=1, label="SLO: p95 500 ms")
    ax.set_xlabel("throughput at each step (requests/s)")
    ax.set_ylabel("p95 latency (ms)")
    ax.set_title("e1: latency as load grows (spread workload, median runs)")
    style(ax)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(out / "e1_fig3_latency.png", dpi=200)


def write_markdown(s, out):
    cols = [("tasks", "tasks"), ("workload", "workload"), ("max_rps", "max req/s"), ("bookings_per_s", "bookings/s"),
            ("p50_ms", "p50 ms"), ("p95_ms", "p95 ms"), ("p99_ms", "p99 ms"), ("error_pct", "errors %"),
            ("speedup", "speedup"), ("efficiency_pct", "efficiency %"), ("runs", "runs")]
    if "double_booked_slots" in s:
        cols += [("double_booked_slots", "double-booked"), ("lost_bookings", "lost")]
    lines = ["| " + " | ".join(h for _, h in cols) + " |", "|" + "---|" * len(cols)]
    for _, r in s.iterrows():
        cells = []
        for k, _ in cols:
            v = r.get(k)
            cells.append("–" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v))
        lines.append("| " + " | ".join(cells) + " |")
    (out / "e1_summary.md").write_text(
        "# E1 scale-out: median of 3 runs per setting\n\n" + "\n".join(lines) + "\n\n"
        "Max sustainable throughput = the best step with p95 ≤ 500 ms and errors ≤ 1%. "
        "Efficiency = throughput(N) / (N × throughput(1)).\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--local", default="results/local", help="folder with the run folders")
    ap.add_argument("--out", default="results/e1", help="where the numbers and charts go")
    args = ap.parse_args()
    local, out = Path(args.local), Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    runs, steps = [], []
    for folder in sorted(local.glob("E1-*")):
        got = read_run(folder)
        if got:
            runs.append(got[0])
            steps.extend(got[1])
    if not runs:
        raise SystemExit(f"no E1 runs in {local} (names like E1-4tasks-spread-<UTC>)")
    runs, steps = pd.DataFrame(runs), pd.DataFrame(steps)
    runs.sort_values(["workload", "tasks", "started"]).to_csv(out / "e1_runs.csv", index=False)

    s = summarize(runs)
    s.to_csv(out / "e1_summary.csv", index=False)
    write_markdown(s, out)
    plot_throughput(s, out)
    plot_efficiency(s, out)
    plot_latency(steps, s, out)

    missing = [(w, t) for w in WORKLOADS for t in TASKS if s[(s["workload"] == w) & (s["tasks"] == t)].empty]
    few = s[s["runs"] < 3][["workload", "tasks", "runs"]].values.tolist()
    print((out / "e1_summary.md").read_text())
    if missing:
        print("missing settings (no runs yet):", ", ".join(f"{t} tasks {w}" for w, t in missing))
    if few:
        print("settings with fewer than 3 runs:", ", ".join(f"{t} tasks {w} ({n})" for w, t, n in few))
    print(f"wrote {out}/e1_runs.csv, e1_summary.csv, e1_summary.md, e1_fig1..3")


if __name__ == "__main__":
    main()
