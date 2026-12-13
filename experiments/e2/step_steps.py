"""Every step of the three E2 step tests, in one committed CSV.

step.csv and step-fine.csv keep only each test's best step. The per-step numbers live
in each run's summary.json under results/local/ (gitignored, on the laptop that ran
E2). This copies them into results/e2/step-steps.csv so the report and its figure
don't depend on files only one laptop has.

    python3 experiments/e2/step_steps.py                      # run folders in results/local
    LOCAL=/path/to/results/local python3 experiments/e2/step_steps.py

Columns: test (which step test), step, patients, req_per_s (all requests; about 99%
are holds with MIX=1,99,1,0), error_pct, p50_ms, p95_ms, p99_ms, met_slo (p95 <= 500 ms
and errors <= 1%).
"""

import csv
import json
import os

LOCAL = os.environ.get("LOCAL", "results/local")
OUT = "results/e2/step-steps.csv"

# test name in the CSV -> (summary file with the run name, the run name's column)
SOURCES = [("plus10-1slot", "results/e2/step.csv", "1"),
           ("plus10-1000slots", "results/e2/step.csv", "1000"),
           ("plus1-1slot", "results/e2/step-fine.csv", "1")]


def run_name(path, slots):
    """The run folder name of the step test with this slot count in step.csv / step-fine.csv."""
    with open(path) as f:
        return next(r["run"] for r in csv.DictReader(f) if r["slots"] == slots)


def main():
    with open(OUT, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["test", "run", "step", "patients", "req_per_s", "error_pct", "p50_ms", "p95_ms", "p99_ms", "met_slo"])
        rows = 0
        for test, path, slots in SOURCES:
            run = run_name(path, slots)
            with open(os.path.join(LOCAL, run, "summary.json")) as s:
                steps = json.load(s)["steps"]
            for st in steps:
                w.writerow([test, run, st["step"], st["users"], st["rps"], st["error_pct"],
                            st["p50_ms"], st["p95_ms"], st["p99_ms"], st["met_slo"]])
                rows += 1
    print(f"wrote {OUT} ({rows} steps)")


if __name__ == "__main__":
    main()
