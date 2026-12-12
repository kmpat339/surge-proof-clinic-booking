#!/usr/bin/env python3
"""Turn a directory of loadgen JSON reports into one CSV (and a Markdown table)
for the E6 write-up.

    python3 raft/scripts/e6/summarize.py raft/results/20261212-140000 > summary.md

Writes summary.csv next to the reports: one row per run and stage with
throughput, latencies, holds/bookings per second, error rate and (when priced)
dollars per million bookings."""
import csv
import glob
import json
import os
import sys


def ms(ns):
    return round(ns / 1e6, 2)


def main(d):
    rows = []
    for path in sorted(glob.glob(os.path.join(d, "*.json"))):
        if path.endswith(".check.json"):
            continue
        with open(path) as f:
            r = json.load(f)
        name = os.path.basename(path)[:-5]
        costs = {c["Stage"]: c for c in r.get("Costs") or []}
        faults = r.get("Faults") or []
        for s in r.get("Stages") or []:
            c = costs.get(s["Stage"], {})
            row = {
                "run": name,
                "target": r.get("Target"),
                "workload": r["Config"]["Workload"],
                "stage": s["Label"],
                "req_per_s": round(s["Throughput"]),
                "p50_ms": ms(s["All"]["P50"]),
                "p95_ms": ms(s["All"]["P95"]),
                "p99_ms": ms(s["All"]["P99"]),
                "holds_per_s": round(s["HoldsPerSec"]),
                "bookings_per_s": round(s["BookingsPerSec"]),
                "error_rate": round(s["ErrorRate"], 4),
                "usd_per_m_bookings": round(c.get("PerMBookings", 0), 4),
                "window_usd": round(c.get("WindowAtLoad", 0), 2),
            }
            if faults:
                fr = faults[0]
                row.update({
                    "fault": fr["Event"]["Kind"],
                    "write_gap_s": round(fr["LongestWriteGap"], 3),
                    "recovered_95_s": fr["RecoveredTo95"],
                    "failed_requests": fr["FailedDuringRecovery"],
                })
            rows.append(row)
    if not rows:
        sys.exit(f"no loadgen reports in {d}")
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(os.path.join(d, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
    print("| " + " | ".join(keys) + " |")
    print("|" + "---|" * len(keys))
    for r in rows:
        print("| " + " | ".join(str(r.get(k, "")) for k in keys) + " |")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else ".")
