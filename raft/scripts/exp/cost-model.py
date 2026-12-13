#!/usr/bin/env python3
"""E15 cost model: monthly cost and cost per million bookings vs traffic, for
the Raft store and the managed databases. Analytic (prices x traffic), with
the capacity limits measured in E7 marked when a results directory is given.

    python raft/scripts/exp/cost-model.py                          # defaults below
    python raft/scripts/exp/cost-model.py --results raft/results/<stamp> --rejected 0.9 --window-hours 4

Every assumption is a flag and is printed with the results. Prices: us-east-1
list prices (DynamoDB on-demand after the Nov 2024 cut). Writes summary-cost.csv
and fig-cost.png (with matplotlib) into --results, or the current directory.
"""
import argparse
import csv
import os

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--results", default="", help="run-exp.sh results dir (reads summary-ratio.csv for measured capacity)")
p.add_argument("--raft-hourly", type=float, default=0.2175, help="USD/h for the 3 Raft nodes (terraform output raft_hourly_cost)")
p.add_argument("--window-hours", type=float, default=4, help="hours per day of release-window traffic (the scheduled variants)")
p.add_argument("--rejected", type=float, default=0.9, help="share of hold attempts that are rejected (E7 demand:supply)")
p.add_argument("--dynamo-write", type=float, default=0.625, help="USD per million write request units (on-demand)")
p.add_argument("--dynamo-read", type=float, default=0.125, help="USD per million read request units (on-demand)")
p.add_argument("--dynamo-wcu-hour", type=float, default=0.00065, help="USD per provisioned WCU-hour")
p.add_argument("--aurora-hourly", type=float, default=0.146, help="USD/h for provisioned Aurora (2 x db.t4g.medium; writer + reader)")
p.add_argument("--acu-hour", type=float, default=0.12, help="USD per Aurora Serverless v2 ACU-hour")
p.add_argument("--req-per-acu", type=float, default=500, help="ASSUMPTION: hold requests/s one ACU sustains (measure it if you can)")
p.add_argument("--min-acu", type=float, default=0, help="Serverless v2 minimum ACU (0 = scale to zero when idle)")
p.add_argument("--max-acu", type=float, default=64, help="Serverless v2 maximum ACU")
p.add_argument("--raft-max", type=float, default=40000, help="hold attempts/s the 3 Raft nodes sustain (replaced by E7's measurement)")
p.add_argument("--aurora-max", type=float, default=3000, help="ASSUMPTION: hold attempts/s provisioned Aurora sustains (replaced by E7's measurement)")
p.add_argument("--dynamo-max", type=float, default=0, help="hold attempts/s DynamoDB sustains for this workload; 0 = unlimited (spread keys). "
               "One hot clinic is one partition key: ~1,000 writes/s (replaced by E7's measurement)")
a = p.parse_args()

HOURS_MONTH = 730
rates = [0.1 * 10 ** (i / 4) for i in range(25)]  # 0.1 .. 100,000 req/s


def per_request_dynamo(precheck):
    """USD per hold attempt (+ the confirm write of a successful one)."""
    ok = 1 - a.rejected
    if precheck:  # an eventually consistent read (half a unit) first; only likely winners write
        return 0.5 * a.dynamo_read / 1e6 + ok * a.dynamo_write / 1e6 + ok * a.dynamo_write / 1e6
    return a.dynamo_write / 1e6 + ok * a.dynamo_write / 1e6


# E7 measures hold decisions/s at one offered rate. That is the backend's
# capacity only where it was saturated (errors at that rate); a backend that
# kept up only shows it can do at least that much, so its flag value stands.
measured, saturated = {}, set()
if a.results and os.path.exists(os.path.join(a.results, "summary-ratio.csv")):
    with open(os.path.join(a.results, "summary-ratio.csv")) as f:
        for r in csv.DictReader(f):
            b = r["backend"]
            measured[b] = max(measured.get(b, 0), float(r["hold_decisions_s"] or 0))
            if float(r.get("error_rate") or 0) > 0.01:
                saturated.add(b)


def capacity(backends, default):
    vals = [measured[b] for b in backends if b in measured]
    if not vals:
        return default
    m = max(vals)
    return m if any(b in saturated for b in backends) else max(m, default)


# Capacity per option (hold attempts/s); above it the option cannot carry the
# load at all, so it gets no price.
inf = float("inf")
cap = {"raft (always on)": capacity(["raft"], a.raft_max), "raft (scheduled windows)": capacity(["raft"], a.raft_max),
       "dynamodb on-demand": capacity(["dynamodb"], a.dynamo_max or inf),
       "dynamodb on-demand + precheck": capacity(["dynamodb-precheck"], a.dynamo_max or inf),
       "dynamodb provisioned (sized for the rate)": capacity(["dynamodb"], a.dynamo_max or inf),
       "aurora provisioned": capacity(["aurora", "rds", "postgres"], a.aurora_max),
       # More ACUs do not lift a hot clinic's row-lock limit: where E7 saw
       # Postgres saturate on one clinic, that limit applies here too.
       "aurora serverless v2": min(a.max_acu * a.req_per_acu,
                                   capacity(["aurora", "rds", "postgres"], inf))}

rows = []
for traffic in ("24/7", f"{a.window_hours:g} h/day windows"):
    hours = HOURS_MONTH if traffic == "24/7" else a.window_hours * 30
    for r in rates:
        secs = r * hours * 3600  # hold attempts per month
        bookings = secs * (1 - a.rejected)
        options = {
            "raft (always on)": a.raft_hourly * HOURS_MONTH,
            "raft (scheduled windows)": a.raft_hourly * hours,
            "dynamodb on-demand": secs * per_request_dynamo(False),
            "dynamodb on-demand + precheck": secs * per_request_dynamo(True),
            "dynamodb provisioned (sized for the rate)": r * a.dynamo_wcu_hour * HOURS_MONTH,
            "aurora provisioned": a.aurora_hourly * HOURS_MONTH,
            "aurora serverless v2": a.acu_hour * (max(a.min_acu, r / a.req_per_acu) * hours + a.min_acu * (HOURS_MONTH - hours)),
        }
        if traffic == "24/7":
            del options["raft (scheduled windows)"]  # the same thing when traffic never stops
        for name, usd in options.items():
            ok = r <= cap[name]
            rows.append({"traffic": traffic, "req_s": round(r, 3), "option": name, "capacity_req_s": cap[name],
                         "usd_month": round(usd, 2) if ok else "",
                         "usd_per_m_bookings": round(usd / bookings * 1e6, 4) if bookings and ok else ""})

out = a.results or "."
with open(os.path.join(out, "summary-cost.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
print("assumptions:", {k: v for k, v in vars(a).items() if k != "results"})
print("measured hold decisions/s (E7):", measured or "none given", "| saturated:", sorted(saturated) or "none")
print("capacity used (hold attempts/s):", {k: v for k, v in cap.items()})
for traffic in dict.fromkeys(r["traffic"] for r in rows):
    print(f"\nbreak-even, {traffic}: lowest rate at which each Raft variant is cheapest of all")
    for raft in ("raft (always on)",) + (() if traffic == "24/7" else ("raft (scheduled windows)",)):
        def cheapest(r):
            pts = [x for x in rows if x["traffic"] == traffic and x["req_s"] == round(r, 3) and x["usd_month"] != ""]
            return min(pts, key=lambda x: x["usd_month"])["option"] if pts else None
        best = next((r for r in rates if cheapest(r) == raft), None)
        print(f"  {raft}: {'%.1f req/s' % best if best else 'never in 0.1-100k req/s'}")
print(f"\n{os.path.join(out, 'summary-cost.csv')}")

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except Exception:
    plt = None
if plt:
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.8), sharey=True)
    for ax, traffic in zip(axes, dict.fromkeys(r["traffic"] for r in rows)):
        for name in dict.fromkeys(r["option"] for r in rows):
            pts = [r for r in rows if r["traffic"] == traffic and r["option"] == name and r["usd_per_m_bookings"] != ""]
            ax.plot([r["req_s"] for r in pts], [r["usd_per_m_bookings"] for r in pts], "--" if "raft" in name else "-", label=name)
        limits = {b: measured[b] for b in sorted(saturated)}
        limits["raft"] = cap["raft (always on)"]
        for b, c in limits.items():
            ax.axvline(c, color="gray", lw=.5)
            ax.text(c, ax.get_ylim()[0] if ax.get_ylim()[0] > 0 else 1e-3, f" {b} max", rotation=90, fontsize=7, va="bottom")
        ax.set_xscale("log"); ax.set_yscale("log"); ax.grid(alpha=.3)
        ax.set_xlabel("average hold attempts / s while traffic flows"); ax.set_title(traffic)
    axes[0].set_ylabel("USD per million bookings"); axes[0].legend(fontsize=7)
    fig.suptitle(f"E15 cost per booking ({a.rejected:.0%} of attempts rejected)")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "fig-cost.png"), dpi=150)
    print(os.path.join(out, "fig-cost.png"))
