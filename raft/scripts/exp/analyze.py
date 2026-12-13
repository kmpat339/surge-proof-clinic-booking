#!/usr/bin/env python3
"""Turn a run-exp.sh results directory into one CSV per experiment and, if
matplotlib is installed, the report's figures.

    python raft/scripts/exp/analyze.py raft/results/20261212-140000
    python raft/scripts/exp/analyze.py raft/results/20261212-140000 raft/results/local   # each dir on its own

Writes into each directory: summary-<experiment>.csv and fig-<experiment>.png
(ratio, surge, gray, failover, jitter, catchup, batch, snapshot, multiraft,
soak, escrow, clock - whichever have data). Works on Windows, macOS and Linux
with Python 3.8+; `pip install matplotlib` for the figures.
"""
import csv
import glob
import json
import os
import re
import statistics
import sys

DYNAMO_WRITE = 0.625 / 1e6  # USD per write request unit, on-demand (us-east-1)
DYNAMO_READ = 0.125 / 1e6   # USD per read request unit; an eventually consistent read is half a unit

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except Exception:  # figures are optional
    plt = None


def ms(ns):
    return round(ns / 1e6, 3)


def load(path):
    with open(path) as f:
        return json.load(f)


def write_csv(out, name, rows):
    if not rows:
        return None
    keys = list(dict.fromkeys(k for r in rows for k in r))
    path = os.path.join(out, f"summary-{name}.csv")
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print(f"{path}: {len(rows)} rows")
    return path


def save(fig, out, name):
    path = os.path.join(out, f"fig-{name}.png")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(path)


def read_ts(path):
    with open(path) as f:
        return [{k: (float(v) if k not in ("leader", "event") and v not in ("", None) else v) for k, v in r.items()}
                for r in csv.DictReader(f)]


def statuses(path):
    try:
        return {s["id"]: s for s in load(path)}
    except Exception:
        return {}


def status_delta(d, name, field):
    pre, post = statuses(os.path.join(d, f"{name}.pre.status.json")), statuses(os.path.join(d, f"{name}.post.status.json"))
    return sum(post[i].get(field, 0) - pre.get(i, {}).get(field, 0) for i in post) if post else ""


def metric(path, name):
    """Sum of a Prometheus sample over all its labels in one metrics file."""
    total, found = 0.0, False
    try:
        with open(path) as f:
            for line in f:
                if line.startswith(name + " ") or line.startswith(name + "{"):
                    total += float(line.rsplit(" ", 1)[1])
                    found = True
    except OSError:
        pass
    return total if found else None


def leader_metrics(d, prefix):
    """Pre/post metrics files of the node that led at the end."""
    for post in sorted(glob.glob(os.path.join(d, f"{prefix}.post.metrics.n*.txt"))):
        if metric(post, "raft_is_leader") == 1:
            return post.replace(".post.", ".pre."), post
    return None, None


# ---------------------------------------------------------------- E7 ratio
def ratio(d, out):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "ratio-*.json"))):
        m = re.match(r"ratio-(.+)-(concentrated|spread)-r([\d.]+)-(\d+)\.json", os.path.basename(p))
        if not m:
            continue
        backend, workload, r, rep = m.groups()
        rep_json = load(p)
        s = (rep_json.get("Stages") or [None])[0]
        if not s:
            continue
        hold = s["Ops"].get("hold", {}).get("Outcomes", {})
        attempts = sum(hold.values())
        decided = hold.get("ok", 0) + hold.get("slot_taken", 0)
        cost = (rep_json.get("Costs") or [{}])[0]
        usd = cost.get("Cost", 0)
        extra = rep_json.get("Extra") or {}
        if extra and attempts:  # read-before-write: skipped writes are not billed, the reads are
            secs = rep_json["Config"]["StageSeconds"]
            share = secs / (secs + rep_json["Config"]["Warmup"])
            usd += share * (extra.get("precheck_reads", 0) * 0.5 * DYNAMO_READ - extra.get("precheck_skipped_writes", 0) * DYNAMO_WRITE)
        req = s["Requests"]
        rows.append({
            "backend": backend, "workload": workload, "demand_supply": float(r), "rep": int(rep),
            "offered_req_s": s["Rate"], "answered_req_s": round(s["Throughput"]),
            "hold_decisions_s": round(decided / s["Seconds"]), "holds_granted_s": round(s["HoldsPerSec"]),
            "bookings_s": round(s["BookingsPerSec"]),
            "rejected_share": round(hold.get("slot_taken", 0) / attempts, 4) if attempts else 0,
            "p50_ms": ms(s["All"]["P50"]), "p99_ms": ms(s["All"]["P99"]), "max_ms": ms(s["All"]["Max"]),
            "error_rate": round(s["ErrorRate"], 4),
            "usd_per_m_requests": round(usd / req * 1e6, 4) if req else "",
            "usd_per_m_bookings": round(usd / s["Bookings"] * 1e6, 4) if s["Bookings"] else "",
            "fast_path_rejects": status_delta(d, os.path.basename(p)[:-5], "fast_rejects") if backend == "raft" else "",
        })
    write_csv(out, "ratio", rows)
    if plt and rows:
        for w in sorted({r["workload"] for r in rows}):
            sub = [r for r in rows if r["workload"] == w]
            fig, ax = plt.subplots(1, 3, figsize=(15, 4))
            for b in sorted({r["backend"] for r in sub}):
                pts = sorted((r for r in sub if r["backend"] == b), key=lambda r: r["demand_supply"])
                x = [r["demand_supply"] for r in pts]
                ax[0].plot(x, [r["hold_decisions_s"] for r in pts], "o-", label=b)
                ax[1].plot(x, [r["p99_ms"] for r in pts], "o-", label=b)
                ax[2].plot(x, [r["usd_per_m_requests"] or 0 for r in pts], "o-", label=b)
            for a, t in zip(ax, ["hold decisions / s", "p99 latency (ms)", "USD per million requests"]):
                a.set_xscale("log"); a.set_xlabel("demand : supply"); a.set_title(t); a.grid(alpha=.3)
            ax[1].set_yscale("log"); ax[0].legend()
            fig.suptitle(f"E7 rejection-ratio sweep ({w})")
            save(fig, out, f"ratio-{w}")


# ---------------------------------------------------------------- E8 surge
def surge(d, out):
    rows, series = [], {}
    for p in sorted(glob.glob(os.path.join(d, "surge-*.ts.csv"))):
        name = os.path.basename(p)[len("surge-"):-len(".ts.csv")]
        ts = read_ts(p)
        series[name] = ts
        for t in ts:
            rows.append({"run": name, **t})
    write_csv(out, "surge", rows)
    if plt and series:
        fig, ax = plt.subplots(3, 1, figsize=(10, 9), sharex=True)
        for name, ts in series.items():
            x = [t["t_s"] for t in ts]
            ax[0].plot(x, [t["answered"] for t in ts], label=name)
            ax[1].plot(x, [max(t["p99_ms"], 0.01) for t in ts], label=name)
            ax[2].plot(x, [t["failed"] for t in ts], label=name)
        ax[0].set_ylabel("answered / s"); ax[1].set_ylabel("p99 (ms)"); ax[1].set_yscale("log")
        ax[2].set_ylabel("failed or throttled / s"); ax[2].set_xlabel("seconds"); ax[0].legend(fontsize=8)
        for a in ax:
            a.grid(alpha=.3)
        fig.suptitle("E8 cold surge: idle to peak in one second")
        save(fig, out, "surge")


# ---------------------------------------------------------------- E9 gray failures
def gray(d, out):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "gray-*.json"))):
        if p.endswith(".check.json") or p.endswith(".status.json"):
            continue
        name = os.path.basename(p)[:-5]
        r = load(p)
        ts = read_ts(os.path.join(d, name + ".ts.csv")) if os.path.exists(os.path.join(d, name + ".ts.csv")) else []
        faults = r.get("Faults") or []
        start = faults[0]["Event"]["At"] if faults else None
        end = faults[1]["Event"]["At"] if len(faults) > 1 else None

        def window(lo, hi):
            sel = [t for t in ts if (lo is None or t["t_s"] >= lo) and (hi is None or t["t_s"] < hi)]
            if not sel:
                return "", "", ""
            return (round(statistics.median(t["p99_ms"] for t in sel), 2), round(max(t["p99_ms"] for t in sel), 1),
                    round(min(t["answered"] for t in sel)))
        before = window(None, start) if start else window(None, None)
        during = window(start, end) if start else ("", "", "")
        after = window(end + 2, None) if end else ("", "", "")
        check = ""
        cp = os.path.join(d, name + ".check.txt")
        if os.path.exists(cp):
            with open(cp) as f:
                m = re.search(r"(PASS|FAIL)[^\n]*", f.read())
                check = m.group(0) if m else "no verdict"
        fr = faults[0] if faults else {}
        rows.append({
            "fault": name[len("gray-"):], "node": fr.get("Event", {}).get("Node", ""),
            "p99_ms_before_median": before[0], "p99_ms_during_median": during[0], "p99_ms_during_worst_second": during[1],
            "min_answered_s_during": during[2], "p99_ms_after_median": after[0],
            "longest_write_gap_s": round(fr.get("LongestWriteGap", 0), 3) if fr else "",
            "elections": status_delta(d, name, "elections"), "leader_changes": max(0, len(r.get("Leaders") or []) - 1),
            "error_rate": round(r["Stages"][0]["ErrorRate"], 4) if r.get("Stages") else "",
            "raftcheck": check,
        })
    write_csv(out, "gray", rows)
    if plt and rows:
        fig, ax = plt.subplots(figsize=(11, 4.5))
        names = [r["fault"] for r in rows]
        x = range(len(rows))
        for i, (k, lab) in enumerate([("p99_ms_before_median", "before"), ("p99_ms_during_median", "during"),
                                       ("p99_ms_after_median", "after")]):
            ax.bar([j + (i - 1) * 0.27 for j in x], [r[k] or 0 for r in rows], 0.27, label=lab)
        ax.set_xticks(list(x)); ax.set_xticklabels(names, rotation=30, ha="right", fontsize=8)
        ax.set_yscale("log"); ax.set_ylabel("median per-second p99 (ms)"); ax.legend(); ax.grid(alpha=.3, axis="y")
        ax.set_title("E9 gray failures: p99 before, during and after each fault (raftcheck verdicts in summary-gray.csv)")
        save(fig, out, "gray")


# ---------------------------------------------------------------- E10 failover
def failover(d, out):
    rows, by = [], {}
    for p in sorted(glob.glob(os.path.join(d, "failover-*.csv"))):
        with open(p) as f:
            for r in csv.DictReader(f):
                rows.append(r)
                if not r.get("error"):
                    by.setdefault(r["label"], []).append((float(r["leader_s"]), float(r["writes_resumed_s"])))
    write_csv(out, "failover-trials", rows)
    summ = []
    for label, v in sorted(by.items(), key=lambda kv: dur_s(kv[0])):
        for i, what in enumerate(["time_without_leader_s", "writes_resumed_s"]):
            xs = sorted(t[i] for t in v)
            q = lambda p: xs[min(len(xs) - 1, int(p * len(xs)))]
            summ.append({"election_timeout": label, "metric": what, "trials": len(xs), "min": round(xs[0], 3),
                         "p50": round(q(.5), 3), "p90": round(q(.9), 3), "p99": round(q(.99), 3), "max": round(xs[-1], 3)})
    write_csv(out, "failover", summ)
    jit = []
    for p in sorted(glob.glob(os.path.join(d, "jitter-*.json"))):
        if p.endswith(".status.json"):
            continue
        name = os.path.basename(p)[:-5]
        r = load(p)
        secs = r["Stages"][0]["Seconds"] if r.get("Stages") else 0
        e = status_delta(d, name, "elections")
        jit.append({"election_timeout": name[len("jitter-"):], "seconds": round(secs), "elections": e,
                    "elections_per_hour": round(e / secs * 3600, 1) if secs and e != "" else "",
                    "p99_ms": ms(r["Stages"][0]["All"]["P99"]) if r.get("Stages") else ""})
    write_csv(out, "jitter", jit)
    if plt and by:
        fig, ax = plt.subplots(figsize=(8, 4.5))
        for label, v in sorted(by.items(), key=lambda kv: dur_s(kv[0])):
            xs = sorted(t[1] for t in v)
            ax.step(xs, [(i + 1) / len(xs) for i in range(len(xs))], where="post", label=f"timeout {label}")
        for x, lab in [(30, "Aurora, documented ~30 s"), (60, "RDS Multi-AZ, documented 60-120 s")]:
            ax.axvline(x, ls="--", c="gray"); ax.text(x, 0.05, lab, rotation=90, fontsize=8, va="bottom")
        ax.set_xscale("log"); ax.set_xlabel("seconds from leader crash until writes succeed again")
        ax.set_ylabel("share of trials"); ax.grid(alpha=.3); ax.legend()
        ax.set_title("E10 failover time (CDF)")
        save(fig, out, "failover")


def dur_s(s):
    m = re.match(r"([\d.]+)(ms|s|m)$", s)
    if not m:
        return 0
    v, u = float(m.group(1)), m.group(2)
    return v / 1000 if u == "ms" else v * 60 if u == "m" else v


# ---------------------------------------------------------------- E11 catch-up
def catchup(d, out):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "catchup-*.catchup.json")), key=lambda p: dur_s(load(p).get("Label") or "0s")):
        c = load(p)
        name = os.path.basename(p)[:-len(".catchup.json")]
        rep = os.path.join(d, name + ".json")
        p99 = ""
        if os.path.exists(rep):
            ts = os.path.join(d, name + ".ts.csv")
            if os.path.exists(ts):
                heal_at = 10 + dur_s(c["Label"])
                sel = [t for t in read_ts(ts) if heal_at <= t["t_s"] < heal_at + max(5, c["Seconds"] + 2)]
                p99 = round(max((t["p99_ms"] for t in sel), default=0), 1)
        rows.append({"outage": c["Label"], "node": c["Node"], "entries_behind": c["LagEntries"],
                     "catch_up_s": round(c["Seconds"], 3), "snapshots_installed": c["SnapshotsInstalled"],
                     "leader_worst_p99_ms_while_catching_up": p99})
    write_csv(out, "catchup", rows)


# ---------------------------------------------------------------- E12 batching
def batch(d, out):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "batch-*.json"))):
        if ".status." in p:
            continue
        name = os.path.basename(p)[:-5]
        m = re.match(r"batch-(.+)-b(\d+)", name)
        r = load(p)
        pre, post = leader_metrics(d, name)
        fs = ops = None
        if post:
            fs = (metric(post, "raft_fsync_seconds_count") or 0) - (metric(pre, "raft_fsync_seconds_count") or 0)
            ops = (metric(post, "raft_fsync_batch_ops_sum") or 0) - (metric(pre, "raft_fsync_batch_ops_sum") or 0)
        for s in r.get("Stages") or []:
            rows.append({"disk": m.group(1), "max_batch": int(m.group(2)), "offered_req_s": s["Rate"],
                         "answered_req_s": round(s["Throughput"]), "p50_ms": ms(s["All"]["P50"]),
                         "p99_ms": ms(s["All"]["P99"]), "error_rate": round(s["ErrorRate"], 4),
                         "leader_fsyncs_whole_run": round(fs) if fs is not None else "",
                         "ops_per_fsync_whole_run": round(ops / fs, 1) if fs else ""})
    write_csv(out, "batch", rows)
    if plt and rows:
        fig, ax = plt.subplots(figsize=(8, 4.5))
        for key in sorted({(r["disk"], r["max_batch"]) for r in rows}):
            pts = [r for r in rows if (r["disk"], r["max_batch"]) == key]
            ax.plot([r["answered_req_s"] for r in pts], [r["p99_ms"] for r in pts], "o-", label=f"{key[0]}, max batch {key[1]}")
        ax.set_xlabel("answered requests / s"); ax.set_ylabel("p99 (ms)"); ax.set_yscale("log"); ax.grid(alpha=.3)
        ax.legend(); ax.set_title("E12 batching: latency vs throughput")
        save(fig, out, "batch")


# ---------------------------------------------------------------- E13 snapshots
def snapshot(d, out):
    rows, series = [], {}
    for p in sorted(glob.glob(os.path.join(d, "snapshot-*.json")), key=lambda p: int(re.findall(r"\d+", os.path.basename(p))[0])):
        name = os.path.basename(p)[:-5]
        n = int(name.split("-")[1])
        r = load(p)
        ts = read_ts(os.path.join(d, name + ".ts.csv"))
        series[n] = ts
        pre, post = leader_metrics(d, name)
        enc = cnt = size = None
        if post:
            cnt = (metric(post, "raft_store_snapshot_encode_seconds_count") or 0) - (metric(pre, "raft_store_snapshot_encode_seconds_count") or 0)
            enc = (metric(post, "raft_store_snapshot_encode_seconds_sum") or 0) - (metric(pre, "raft_store_snapshot_encode_seconds_sum") or 0)
            size = (metric(post, "raft_store_snapshot_bytes_sum") or 0) - (metric(pre, "raft_store_snapshot_bytes_sum") or 0)
        s = r["Stages"][0]
        rows.append({"state_slots": n, "p99_ms": ms(s["All"]["P99"]), "max_ms": ms(s["All"]["Max"]),
                     "worst_second_p99_ms": round(max(t["p99_ms"] for t in ts), 1),
                     "worst_second_answered": round(min(t["answered"] for t in ts[1:-1] or ts)),
                     "snapshots": round(cnt) if cnt is not None else "",
                     "mean_encode_pause_s": round(enc / cnt, 3) if cnt else "",
                     "mean_snapshot_mb": round(size / cnt / 1e6, 1) if cnt else ""})
    write_csv(out, "snapshot", rows)
    if plt and series:
        fig, ax = plt.subplots(figsize=(10, 4))
        for n, ts in series.items():
            ax.plot([t["t_s"] for t in ts], [max(t["p99_ms"], 0.01) for t in ts], label=f"{n:,} slots of state")
        ax.set_yscale("log"); ax.set_xlabel("seconds"); ax.set_ylabel("p99 per second (ms)"); ax.grid(alpha=.3)
        ax.legend(); ax.set_title("E13 snapshot pauses vs state size (spikes = snapshots)")
        save(fig, out, "snapshot")


# ---------------------------------------------------------------- E14 Multi-Raft
def multiraft(d, out):
    rows = []
    for p in sorted(glob.glob(os.path.join(d, "multiraft-g*.json"))):
        if ".status." in p:
            continue
        g = int(re.findall(r"g(\d+)", os.path.basename(p))[0])
        for s in load(p).get("Stages") or []:
            rows.append({"groups": g, "offered_req_s": s["Rate"], "answered_req_s": round(s["Throughput"]),
                         "p50_ms": ms(s["All"]["P50"]), "p99_ms": ms(s["All"]["P99"]), "error_rate": round(s["ErrorRate"], 4)})
    write_csv(out, "multiraft", rows)
    if plt and rows:
        fig, ax = plt.subplots(figsize=(8, 4.5))
        for g in sorted({r["groups"] for r in rows}):
            pts = [r for r in rows if r["groups"] == g]
            ax.plot([r["offered_req_s"] for r in pts], [r["answered_req_s"] for r in pts], "o-", label=f"{g} group(s)")
        ax.set_xlabel("offered req/s"); ax.set_ylabel("answered req/s"); ax.grid(alpha=.3); ax.legend()
        ax.set_title("E14 Multi-Raft: one leader per machine")
        save(fig, out, "multiraft")


def soak(d, out):
    p = os.path.join(d, "soak.ts.csv")
    if not os.path.exists(p):
        return
    ts = read_ts(p)
    rows = []
    for m in range(0, int(ts[-1]["t_s"]) // 60 + 1):
        sel = [t for t in ts if m * 60 <= t["t_s"] < (m + 1) * 60]
        if len(sel) >= 30:  # leave out the last, partial minute
            rows.append({"minute": m, "answered_s": round(statistics.mean(t["answered"] for t in sel)),
                         "p99_ms_median": round(statistics.median(t["p99_ms"] for t in sel), 2),
                         "p99_ms_worst": round(max(t["p99_ms"] for t in sel), 1), "failed": int(sum(t["failed"] for t in sel))})
    write_csv(out, "soak", rows)
    # The leader's /status, sampled once a minute: log entries not yet
    # compacted into a snapshot (bounded = the log does not grow forever).
    # Files are soak-HHMM (UTC), the first one about a minute into the run.
    log, first = [], None
    for f in sorted(glob.glob(os.path.join(d, "soak-*.status.json"))):
        hhmm = re.findall(r"soak-(\d{2})(\d{2})\.status", os.path.basename(f))
        lead = next((x for x in statuses(f).values() if x.get("role") == "leader"), None)
        if not hhmm or not lead:
            continue
        now = int(hhmm[0][0]) * 60 + int(hhmm[0][1])
        first = now if first is None else first
        log.append(((now - first) % 1440 + 1, lead["last_index"] - lead.get("snapshot_index", 0), lead.get("snapshots_taken", 0)))
    if not plt:
        return
    fig, axes = plt.subplots(3 if log else 2, 1, figsize=(10, 9 if log else 6.5), sharex=True)
    mins = [t["t_s"] / 60 for t in ts]
    ax = axes[0]
    ax.plot(mins, [max(t["p99_ms"], 0.01) for t in ts], color="tab:blue", alpha=.25, lw=.7, label="p99, each second")
    ax.plot([r["minute"] + .5 for r in rows], [r["p99_ms_median"] for r in rows], "o-", color="tab:blue", label="p99, median per minute")
    ax.plot(mins, [max(t["p50_ms"], 0.01) for t in ts], color="tab:green", alpha=.6, lw=.7, label="p50, each second")
    ax.set_yscale("log"); ax.set_ylabel("latency (ms)"); ax.legend(fontsize=8, loc="upper right")
    ax = axes[1]
    ax.plot(mins, [t["answered"] for t in ts], label="answered / s")
    ax.plot(mins, [t["failed"] for t in ts], color="tab:red", label="failed / s")
    ax.set_ylabel("requests / s"); ax.set_ylim(bottom=0); ax.legend(fontsize=8, loc="lower right")
    if log:
        ax = axes[2]
        ax.plot([m for m, _, _ in log], [n for _, n, _ in log], "o-", label="log entries not yet in a snapshot")
        ax.set_ylabel("entries"); ax.set_ylim(bottom=0); ax.legend(fontsize=8, loc="upper left")
        ax2 = ax.twinx()
        ax2.step([m for m, _, _ in log], [c for _, _, c in log], where="post", color="tab:gray", label="snapshots taken")
        ax2.set_ylabel("snapshots taken"); ax2.legend(fontsize=8, loc="upper right")
    events = [t for t in ts if t.get("event")]
    for ax in axes:
        ax.grid(alpha=.3)
        for t in events:
            ax.axvline(t["t_s"] / 60, color="tab:red", ls="--", lw=.8)
    for t in events:
        axes[0].text(t["t_s"] / 60, axes[0].get_ylim()[1], " " + t["event"].strip(";"), fontsize=8, va="top", color="tab:red")
    axes[-1].set_xlabel("minutes")
    fail = sum(r["failed"] for r in rows)
    fig.suptitle(f"Soak: {len(rows)} min at {round(statistics.mean(r['answered_s'] for r in rows)):,} req/s, {fail:,} failed")
    save(fig, out, "soak")


# ---------------------------------------------------------------- local: escrow and clock
def local(d, out):
    p = os.path.join(d, "escrow.csv")
    if os.path.exists(p) and plt:
        with open(p) as f:
            rows = list(csv.DictReader(f))
        fig, ax = plt.subplots(1, 2, figsize=(11, 4))
        for skew in sorted({r["skew"] for r in rows}):
            pts = sorted((r for r in rows if r["skew"] == skew), key=lambda r: dur_s(r["interval"]))
            x = [dur_s(r["interval"]) for r in pts]
            ax[0].plot(x, [100 * float(r["false_soldout_share_of_attempts"]) for r in pts], "o-", label=skew)
            ax[1].plot(x, [float(r["sellout_s"]) for r in pts], "o-", label=skew)
        for a, t in zip(ax, ["false 'sold out' (% of attempts)", "seconds to sell out"]):
            a.set_xscale("log"); a.set_xlabel("rebalancer period (s)"); a.set_title(t); a.grid(alpha=.3); a.legend()
        fig.suptitle("Escrow: cost of splitting a dose pool over 3 groups")
        save(fig, out, "escrow")
    p = os.path.join(d, "clock.csv")
    if os.path.exists(p) and plt:
        with open(p) as f:
            rows = list(csv.DictReader(f))
        fig, ax = plt.subplots(figsize=(10, 4))
        for off in dict.fromkeys(r["offset"] for r in rows):
            pts = [r for r in rows if r["offset"] == off]
            ax.plot([float(r["t_s"]) for r in pts], [float(r["fsm_minus_true_ms"]) for r in pts], label=f"node 2 clock {off}")
        ax.set_xlabel("seconds (leader: correct node, then the skewed one, then correct again)")
        ax.set_ylabel("replicated time - true time (ms)"); ax.grid(alpha=.3); ax.legend(fontsize=8)
        ax.set_title("Clock skew: how far hold expiry drifts (it never runs backwards)")
        save(fig, out, "clock")


def main(dirs):
    for d in dirs:
        out = d
        for fn in (ratio, surge, gray, failover, catchup, batch, snapshot, multiraft, soak, local):
            try:
                fn(d, out)
            except Exception as e:  # one broken experiment must not hide the others
                print(f"{fn.__name__}: skipped ({e})", file=sys.stderr)
    if plt is None:
        print("(no matplotlib: CSVs only; `pip install matplotlib` for the figures)")


if __name__ == "__main__":
    main(sys.argv[1:] or ["."])
