"""E1 CloudWatch numbers: what ran out at the max step, the booking servers' CPU or DynamoDB?

For every finished E1 run in results/local/ (a folder with check.json) it asks CloudWatch for
- booking CPU (ECS service average and maximum) in the max sustainable step and in the
  step after it, where the run went over the SLO
- DynamoDB read and write throttles and failed conditional writes over the whole run

and writes results/e1/e1_metrics.csv (one row per run) and e1_metrics_summary.csv (median
per setting). Needs AWS credentials; CloudWatch keeps the numbers after the stack is
destroyed, since the table, cluster and service names stay the same. Run it from the repo root:

    python3 experiments/e1-aws/e1_metrics.py

CloudWatch has 1-minute points and the steps are 60 s long but don't start on the minute,
so a step's numbers come from the minutes it overlaps (its CPU max is the highest of them).
"""

import csv
import json
import re
import statistics
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

LOCAL = Path("results/local")
OUT = Path("results/e1")
TABLE, CLUSTER, SERVICE = "clinic-slots", "clinic-cluster", "clinic-booking"
RUN_NAME = re.compile(r"^E1-(\d+)tasks-(spread|conc)-(\d{8}T\d{6}Z)$")


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def cw(namespace, metric, stat, start, end, dims):
    """One CloudWatch statistic over whole minutes start..end: Sum adds, Maximum takes the
    highest, Average averages the minutes. No data points (nothing happened) is 0."""
    start = start.replace(second=0)
    if end.second:
        end = end.replace(second=0) + timedelta(minutes=1)
    out = subprocess.run(
        ["aws", "cloudwatch", "get-metric-statistics", "--namespace", namespace, "--metric-name", metric,
         "--statistics", stat, "--start-time", iso(start), "--end-time", iso(end), "--period", "60",
         "--dimensions", *dims, "--output", "json"],
        check=True, capture_output=True, text=True).stdout
    points = [p[stat] for p in json.loads(out)["Datapoints"]]
    if not points:
        return 0.0
    if stat == "Sum":
        return sum(points)
    if stat == "Maximum":
        return max(points)
    return sum(points) / len(points)


def step_windows(run):
    """(max step, the step after it) as (start, end) datetimes; steps.csv's utc is a step's end."""
    rows = list(csv.DictReader(open(run / "steps.csv")))
    ok = [r for r in rows if r["met_slo"] == "True"]
    if not ok:
        return None, None
    best = max(ok, key=lambda r: float(r["rps"]))
    end = datetime.strptime(best["utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    nxt = [r for r in rows if int(r["step"]) == int(best["step"]) + 1]
    over = None
    if nxt:
        e2 = datetime.strptime(nxt[0]["utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        over = (end, e2)
    return (end - timedelta(seconds=60), end), over


def main():
    ecs = [f"Name=ClusterName,Value={CLUSTER}", f"Name=ServiceName,Value={SERVICE}"]
    ddb = [f"Name=TableName,Value={TABLE}"]
    rows = []
    for run in sorted(LOCAL.glob("E1-*")):
        m = RUN_NAME.match(run.name)
        if not m or not (run / "check.json").exists():
            continue
        tasks, workload = int(m[1]), m[2]
        best, over = step_windows(run)
        if not best:
            continue
        stages = list(csv.DictReader(open(run / "stages.csv")))
        start = datetime.strptime(stages[0]["utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        steps = list(csv.DictReader(open(run / "steps.csv")))
        end = datetime.strptime(steps[-1]["utc"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        row = {
            "run": run.name, "tasks": tasks, "workload": workload,
            "cpu_avg_pct_at_max": round(cw("AWS/ECS", "CPUUtilization", "Average", *best, ecs), 1),
            "cpu_max_pct_at_max": round(cw("AWS/ECS", "CPUUtilization", "Maximum", *best, ecs), 1),
            "cpu_avg_pct_over": round(cw("AWS/ECS", "CPUUtilization", "Average", *over, ecs), 1) if over else "",
            "cpu_max_pct_over": round(cw("AWS/ECS", "CPUUtilization", "Maximum", *over, ecs), 1) if over else "",
            "read_throttles": int(cw("AWS/DynamoDB", "ReadThrottleEvents", "Sum", start, end, ddb)),
            "write_throttles": int(cw("AWS/DynamoDB", "WriteThrottleEvents", "Sum", start, end, ddb)),
            "conditional_check_failed": int(cw("AWS/DynamoDB", "ConditionalCheckFailedRequests", "Sum", start, end, ddb)),
        }
        rows.append(row)
        print(f"{run.name}: CPU at max {row['cpu_avg_pct_at_max']}% avg / {row['cpu_max_pct_at_max']}% max, "
              f"over {row['cpu_avg_pct_over']}% / {row['cpu_max_pct_over']}%, "
              f"throttles r={row['read_throttles']} w={row['write_throttles']}")

    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "e1_metrics.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    cols = [c for c in rows[0] if c not in ("run", "tasks", "workload")]
    summary = []
    for key in sorted({(r["tasks"], r["workload"]) for r in rows}, key=lambda k: (k[1], k[0])):
        group = [r for r in rows if (r["tasks"], r["workload"]) == key]
        s = {"tasks": key[0], "workload": key[1], "runs": len(group)}
        for c in cols:
            vals = [float(r[c]) for r in group if r[c] != ""]
            s[c] = round(statistics.median(vals), 1) if vals else ""
        summary.append(s)
    with open(OUT / "e1_metrics_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0]))
        w.writeheader()
        w.writerows(summary)
    print(f"wrote {OUT}/e1_metrics.csv and e1_metrics_summary.csv")


if __name__ == "__main__":
    main()
