"""Hold rate and latency during the rush itself, for every E2 rush run.

summary.csv's holds_per_s is Locust's average over the whole run, including the
2 s before the crowd arrives and the fade after it, so it understates the rate
during the rush. This reads each run's history log (one line per hold, with its
start and end time) and its stages.csv (when the spike started and when it ended),
and keeps only the holds that started during the spike.

    python3 experiments/e2/rush_rates.py      # writes results/e2/rush_rates.csv

Needs the run folders in results/local/ (gitignored, on the laptop that ran E2).
"""

import csv
import glob
import json
import os
import statistics

SUMMARY = "results/e2/summary.csv"
OUT = "results/e2/rush_rates.csv"


def spike_window(run_dir):
    """(start, end) of the spike in unix ns, from stages.csv: spike row to fade row."""
    with open(os.path.join(run_dir, "stages.csv")) as f:
        stages = {row["stage"]: int(row["epoch_ms"]) * 1_000_000 for row in csv.DictReader(f)}
    return stages["spike"], stages["fade"]


def holds_in(run_dir, start, end):
    """Latencies in ms of every hold that started inside [start, end)."""
    lat = []
    for path in glob.glob(os.path.join(run_dir, "history", "*.jsonl")):
        with open(path) as f:
            for line in f:
                h = json.loads(line)
                if h["op"] == "hold" and start <= h["start"] < end:
                    lat.append((h["end"] - h["start"]) / 1e6)
    return lat


def pct(values, p):
    """p-th percentile (nearest rank) of a list."""
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * len(s) + 0.5)) - 1)]


def main():
    with open(SUMMARY) as f:
        runs = list(csv.DictReader(f))
    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["run", "rush_seconds", "rush_holds", "rush_holds_per_s",
                    "rush_p50_ms", "rush_p95_ms", "rush_p99_ms"])
        for r in runs:
            d = os.path.join("results/local", r["run"])
            start, end = spike_window(d)
            lat = holds_in(d, start, end)
            secs = (end - start) / 1e9
            w.writerow([r["run"], round(secs, 2), len(lat), round(len(lat) / secs, 1),
                        round(statistics.median(lat), 1), round(pct(lat, 95), 1), round(pct(lat, 99), 1)])
    print(f"wrote {OUT} ({len(runs)} runs)")


if __name__ == "__main__":
    main()
