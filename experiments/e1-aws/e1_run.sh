#!/usr/bin/env bash
# One E1 run: reseed the slot table, run the step test from inside AWS, then check the
# table for double-booked and lost slots. Set the task count first (./setup.sh tasks N).
#
#   experiments/e1-aws/e1_run.sh 4 spread
#   experiments/e1-aws/e1_run.sh 4 conc
#
# Steps grow with the task count (50 users x tasks per step, up to 2000 x tasks), so every
# run takes a similar number of steps; each user makes about 1 request per second.
#
# Seed size: one task booked ~10,500 of 50,000 slots in a run, and bookings grow with
# throughput, so spread runs get max(500, 250 x tasks) clinics x 2 types x 50 slots
# (at most ~40% booked by the end). Concentrated runs only use clinic-1, so 10 clinics.
set -euo pipefail
cd "$(dirname "$0")/../.."

n="${1:-}" w="${2:-}"
[[ "$n" =~ ^[0-9]+$ ]] && [[ "$w" =~ ^(spread|conc)$ ]] || { echo "usage: $0 <tasks> <spread|conc>" >&2; exit 2; }
if [ "$w" = conc ]; then
  wl=concentrated clinics=10
else
  wl=spread clinics=$((250 * n > 500 ? 250 * n : 500))
fi

before="$(ls -d results/local/E1-"${n}"tasks-"$w"-* 2>/dev/null | tail -1 || true)"

./setup.sh seed --clinics "$clinics" --slots-per-type 50
# NO_COLOR: plain output instead of the full-screen view, which waits for q at the end.
# Locust exits 1 when a step went over the error limit; the results are still downloaded.
NO_COLOR=1 ./setup.sh loadtest --name "E1-${n}tasks-$w" --shape step --workload "$wl" \
  -e STEP_START=$((50 * n)) -e STEP_ADD=$((50 * n)) -e STEP_MAX=$((2000 * n)) ||
  echo "loadtest exited non-zero; checking the table anyway"

run="$(ls -d results/local/E1-"${n}"tasks-"$w"-* 2>/dev/null | tail -1 || true)"
if [ -z "$run" ] || [ "$run" = "$before" ]; then
  echo "no new results folder for E1-${n}tasks-$w: nothing to check (rerun this one)" >&2
  exit 1
fi
go run ./src/check -table clinic-slots "$run"
