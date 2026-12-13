"""E5 failure mid-rush: do bookings stay correct when servers die during a surge, and how
long until the system recovers?

Reads the E5 runs in results/local/ and the fault log results/local/faults.csv
(written by ./setup.sh fault), and writes the numbers and charts for the report to
results/e5/. Run it from the repo root:

    python3 experiments/e5-aws/e5_analysis.py

A run is a spike load test named E5-<label>, e.g. results/local/E5-F1-20261212T160000Z/,
with a fault injected during it (./setup.sh fault kill-tasks 1 --label F1 --delay 90).
Runs are matched to their fault by time: the fault whose fault_start falls inside the
run. The label in the run name groups the runs (F1, F2, F3, F4, F1h, F1h-10s, ...).

Per run, with t0 = the moment the fault was injected:
- pre-failure throughput: answered requests/s over the 60 s before t0
- failure window: t0 until capacity was restored (faults.csv), else 120 s
- failed requests and error rate in the window: no answer, 5xx, timeouts (history
  outcome unknown / error / busy), the requests a patient actually lost
- retried operations in the window (attempts > 1: the same idempotency key resent)
- ALB stopped routing / replacement launched / capacity restored: seconds after t0
- recovery: seconds after t0 until throughput (10 s rolling) is back to 95% of
  pre-failure; 0 if it never dropped below that
- p95 spike: the worst 5 s p95 in the failure window vs the p95 before
- correctness from src/check (check.json in the run folder: run
  `go run ./src/check -table clinic-slots <run folder>` before the next seed)

Per label it reports the median of the runs (3 per fault in the proposal).

Outputs (results/e5/):
  e5_runs.csv, e5_summary.csv, e5_summary.md
  e5_fig1_timelines.png    throughput and failures around the fault, one panel per fault
  e5_fig2_recovery.png     detection, replacement, capacity restored, recovery per fault
  e5_fig3_errors.png       failed requests and error rate in the failure window per fault
"""

import argparse
import csv
import json
import re
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

RUN_NAME = re.compile(r"^E5-(.+)-(\d{8}T\d{6}Z)$")
ANSWERED = {"ok", "slot_taken", "patient_has_hold", "not_found", "hold_expired"}  # a definite answer
FAILED = {"unknown", "error", "busy"}  # the patient got no answer, or an error
PRE_S, POST_S, DEFAULT_WINDOW_S = 60, 180, 120


def read_faults(path):
    """faults.csv rows, grouped into one fault per fault_start (label, events by name -> epoch ms)."""
    if not path.exists():
        raise SystemExit(f"no fault log at {path} (./setup.sh fault writes results/local/faults.csv)")
    faults, current = [], None
    with open(path) as f:
        for row in csv.DictReader(f):
            ms = int(row["epoch_ms"])
            if row["event"] == "fault_start":
                current = {"label": row["label"], "start_ms": ms, "events": {}, "detail": row["detail"]}
                faults.append(current)
            elif current is not None and row["label"] == current["label"]:
                current["events"].setdefault(row["event"], ms)  # first occurrence of each event
    return faults


def read_history(folder):
    ops = []
    for path in (folder / "history").glob("*.jsonl"):
        with open(path) as f:
            for line in f:
                o = json.loads(line)
                ops.append((o["start"] // 10**6, o["end"] // 10**6, o["outcome"], o.get("attempts", 1)))
    return pd.DataFrame(ops, columns=["start_ms", "end_ms", "outcome", "attempts"])


def timeline(h, t0_ms):
    """Per second relative to t0: answered/s, failed/s and p95 latency (by answer time)."""
    h = h.assign(sec=((h["end_ms"] - t0_ms) // 1000).astype(int), lat=h["end_ms"] - h["start_ms"],
                 answered=h["outcome"].isin(ANSWERED), failed=h["outcome"].isin(FAILED))
    per = h.groupby("sec").agg(answered=("answered", "sum"), failed=("failed", "sum"))
    full = pd.RangeIndex(per.index.min(), per.index.max() + 1, name="sec")
    per = per.reindex(full, fill_value=0)
    per["rolling10"] = per["answered"].rolling(10, min_periods=1).mean()
    h["bucket5"] = h["sec"] // 5 * 5
    p95 = h[h["answered"]].groupby("bucket5")["lat"].quantile(0.95)
    return per, p95


def analyse_run(folder, label, fault):
    h = read_history(folder)
    if h.empty:
        return None, None
    events = fault["events"]
    t0 = events.get("injected", fault["start_ms"])

    def after(name):
        return round((events[name] - t0) / 1000, 1) if name in events else None

    per, p95 = timeline(h, t0)
    pre = per.loc[-PRE_S:-1]
    pre_rps = pre["answered"].mean() if len(pre) else float("nan")
    restored = after("capacity_restored") or after("redis_available")
    window_s = restored if restored and restored > 0 else DEFAULT_WINDOW_S
    win = h[(h["end_ms"] >= t0) & (h["end_ms"] < t0 + window_s * 1000)]
    failed = int(win["outcome"].isin(FAILED).sum())
    total = len(win)

    # recovery to 95% of pre-failure throughput (10 s rolling)
    post = per.loc[0:POST_S, "rolling10"]
    recovery = None
    if len(post) and pre_rps == pre_rps and pre_rps > 0:
        low_at = post.idxmin()
        if post.min() >= 0.95 * pre_rps:
            recovery = 0.0
        else:
            back = post.loc[low_at:][post.loc[low_at:] >= 0.95 * pre_rps]
            recovery = float(back.index[0]) if len(back) else None

    pre_p95 = p95.loc[-PRE_S:-1].median() if len(p95.loc[-PRE_S:-1]) else float("nan")
    win_p95 = p95.loc[0:window_s]
    row = {
        "run": folder.name, "label": label, "fault": fault["label"], "detail": fault["detail"],
        "pre_rps": round(pre_rps, 1), "window_s": window_s,
        "failed_in_window": failed, "requests_in_window": total,
        "error_pct_in_window": round(100 * failed / total, 2) if total else None,
        "retried_ops_in_window": int((win["attempts"] > 1).sum()),
        "alb_stopped_routing_s": after("alb_stopped_routing"),
        "replacement_launched_s": after("replacement_launched"),
        "capacity_restored_s": after("capacity_restored"),
        "redis_down_s": after("redis_down"), "redis_available_s": after("redis_available"),
        "recovery_95_s": recovery,
        "p95_before_ms": round(pre_p95, 1) if pre_p95 == pre_p95 else None,
        "p95_peak_ms": round(win_p95.max(), 1) if len(win_p95) else None,
    }
    check = folder / "check.json"
    if check.exists():
        c = json.loads(check.read_text())
        row["double_booked_slots"] = c.get("double_booked_slots")
        row["lost_bookings"] = len(c.get("lost_bookings") or []) if c.get("table_checked") else None
    return row, per.assign(run=folder.name, label=label).reset_index()


def match_fault(folder, faults):
    h = read_history(folder)
    if h.empty:
        return None
    lo, hi = h["start_ms"].min(), h["end_ms"].max()
    inside = [f for f in faults if lo <= f["start_ms"] <= hi]
    return inside[0] if inside else None


NUMERIC = ["pre_rps", "failed_in_window", "requests_in_window", "error_pct_in_window", "retried_ops_in_window",
           "alb_stopped_routing_s", "replacement_launched_s", "capacity_restored_s", "redis_down_s",
           "redis_available_s", "recovery_95_s", "p95_before_ms", "p95_peak_ms"]


def fault_order(label):
    """F1, F1h, F1h-10s, F2, F3, F4, then anything else."""
    m = re.match(r"F(\d+)(.*)", label)
    return (int(m.group(1)), m.group(2)) if m else (99, label)


def summarize(runs):
    rows = []
    for label in sorted(runs["label"].unique(), key=fault_order):
        g = runs[runs["label"] == label]
        r = {"label": label, "runs": len(g)}
        for col in NUMERIC:
            vals = pd.to_numeric(g[col], errors="coerce").dropna()
            r[col] = round(vals.median(), 1) if len(vals) else None
        for col in ("double_booked_slots", "lost_bookings"):
            if col in g:
                vals = pd.to_numeric(g[col], errors="coerce").dropna()
                r[col] = int(vals.max()) if len(vals) else None  # the worst run: must be 0
        rows.append(r)
    return pd.DataFrame(rows)


def style(ax):
    ax.grid(axis="y", color="whitesmoke", linewidth=0.8)
    ax.spines[["top", "right"]].set_visible(False)


def plot_timelines(timelines, s, out):
    labels = list(s["label"])
    cols = min(3, len(labels))
    rows = (len(labels) + cols - 1) // cols
    fig, axes = plt.subplots(rows, cols, figsize=(6 * cols, 4.2 * rows), squeeze=False)
    for ax, label in zip(axes.flat, labels):
        for run, t in timelines[timelines["label"] == label].groupby("run"):
            t = t[(t["sec"] >= -PRE_S) & (t["sec"] <= POST_S)]
            ax.plot(t["sec"], t["answered"].rolling(5, min_periods=1).mean(), color="cornflowerblue", linewidth=1.2, alpha=0.8)
            ax.plot(t["sec"], t["failed"].rolling(5, min_periods=1).mean(), color="crimson", linewidth=1.2, alpha=0.8)
        m = s[s["label"] == label].iloc[0]
        ax.axvline(0, color="black", linewidth=1)
        # labels at different heights so close events don't overlap
        for col, name, color, y in [("alb_stopped_routing_s", "ALB stops routing", "grey", 0.95),
                                    ("capacity_restored_s", "capacity restored", "green", 0.80),
                                    ("redis_available_s", "Redis back", "green", 0.80)]:
            if m.get(col) is not None and m.get(col) == m.get(col):
                ax.axvline(m[col], color=color, linestyle="--", linewidth=1)
                ax.text(m[col], ax.get_ylim()[1] * y, " " + name, fontsize=7, color=color, va="top")
        ax.set_title(f"{label} ({int(m['runs'])} run{'s' if m['runs'] != 1 else ''})")
        ax.set_xlabel("seconds since the fault")
        ax.set_ylabel("requests/s (5 s avg)")
        style(ax)
    for ax in list(axes.flat)[len(labels):]:
        ax.axis("off")
    axes.flat[0].plot([], [], color="cornflowerblue", label="answered")
    axes.flat[0].plot([], [], color="crimson", label="failed (no answer / 5xx)")
    axes.flat[0].legend(frameon=False, fontsize=8)
    fig.suptitle("e5: throughput and failures around each fault (every run)")
    fig.tight_layout()
    fig.savefig(out / "e5_fig1_timelines.png", dpi=200)


def plot_recovery(s, out):
    metrics = [("alb_stopped_routing_s", "ALB stops routing", "grey"),
               ("replacement_launched_s", "replacement launched", "cornflowerblue"),
               ("capacity_restored_s", "capacity restored", "green"),
               ("recovery_95_s", "throughput back to 95%", "orange")]
    fig, ax = plt.subplots(figsize=(max(7, 1.6 * len(s)), 5))
    width = 0.8 / len(metrics)
    x = range(len(s))
    for i, (col, name, color) in enumerate(metrics):
        vals = pd.to_numeric(s[col], errors="coerce").fillna(0)
        ax.bar([xi + i * width for xi in x], vals, width, color=color, label=name)
    ax.set_xticks([xi + width * (len(metrics) - 1) / 2 for xi in x], s["label"])
    ax.set_ylabel("seconds after the fault (median of runs)")
    ax.set_title("e5: detection and recovery per fault")
    style(ax)
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(out / "e5_fig2_recovery.png", dpi=200)


def plot_errors(s, out):
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 5))
    a1.bar(s["label"], pd.to_numeric(s["failed_in_window"], errors="coerce").fillna(0), color="crimson")
    a1.set_ylabel("failed requests in the failure window")
    a1.set_title("requests patients lost")
    a2.bar(s["label"], pd.to_numeric(s["error_pct_in_window"], errors="coerce").fillna(0), color="orange")
    a2.axhline(1, color="grey", linestyle=":", linewidth=1)
    a2.set_ylabel("error rate in the failure window (%)")
    a2.set_title("error rate (dotted: the 1% objective)")
    for ax in (a1, a2):
        style(ax)
    fig.suptitle("e5: failures while servers were down (median of runs)")
    fig.tight_layout()
    fig.savefig(out / "e5_fig3_errors.png", dpi=200)


def write_markdown(s, out):
    cols = [("label", "fault"), ("runs", "runs"), ("pre_rps", "req/s before"), ("failed_in_window", "failed"),
            ("error_pct_in_window", "errors %"), ("retried_ops_in_window", "retried"),
            ("alb_stopped_routing_s", "ALB stops (s)"), ("capacity_restored_s", "restored (s)"),
            ("recovery_95_s", "95% back (s)"), ("p95_before_ms", "p95 before"), ("p95_peak_ms", "p95 peak")]
    if "redis_available_s" in s and s["redis_available_s"].notna().any():
        cols.append(("redis_available_s", "Redis back (s)"))
    if "double_booked_slots" in s:
        cols += [("double_booked_slots", "double-booked"), ("lost_bookings", "lost")]
    lines = ["| " + " | ".join(h for _, h in cols) + " |", "|" + "---|" * len(cols)]
    for _, r in s.iterrows():
        cells = ["–" if r.get(k) is None or (isinstance(r.get(k), float) and pd.isna(r.get(k))) else str(r.get(k))
                 for k, _ in cols]
        lines.append("| " + " | ".join(cells) + " |")
    (out / "e5_summary.md").write_text(
        "# E5 failure mid-rush: median of runs per fault\n\n" + "\n".join(lines) + "\n\n"
        "Times are seconds after the fault. Failed = no answer, 5xx or timeout in the failure window "
        "(fault until capacity restored). Double-booked and lost are the worst run and must be 0.\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--local", default="results/local", help="folder with the run folders")
    ap.add_argument("--faults", default="results/local/faults.csv", help="the fault log")
    ap.add_argument("--out", default="results/e5", help="where the numbers and charts go")
    args = ap.parse_args()
    local, out = Path(args.local), Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    faults = read_faults(Path(args.faults))

    rows, timelines = [], []
    for folder in sorted(local.glob("E5-*")):
        m = RUN_NAME.match(folder.name)
        if not m:
            continue
        fault = match_fault(folder, faults)
        if fault is None:
            print(f"skip {folder.name}: no fault in faults.csv happened during this run")
            continue
        row, tl = analyse_run(folder, m.group(1), fault)
        if row:
            rows.append(row)
            timelines.append(tl)
    if not rows:
        raise SystemExit(f"no E5 runs with a matching fault in {local}")
    runs, timelines = pd.DataFrame(rows), pd.concat(timelines)
    runs.to_csv(out / "e5_runs.csv", index=False)
    s = summarize(runs)
    s.to_csv(out / "e5_summary.csv", index=False)
    write_markdown(s, out)
    plot_timelines(timelines, s, out)
    plot_recovery(s, out)
    plot_errors(s, out)

    print((out / "e5_summary.md").read_text())
    few = s[s["runs"] < 3][["label", "runs"]].values.tolist()
    if few:
        print("faults with fewer than 3 runs:", ", ".join(f"{l} ({n})" for l, n in few))
    print(f"wrote {out}/e5_runs.csv, e5_summary.csv, e5_summary.md, e5_fig1..3")


if __name__ == "__main__":
    main()
