#!/usr/bin/env bash
# One E5 run: seed, spike load test in AWS, the fault injected mid-spike, then the check.
#
#   experiments/e5-aws/e5_run.sh F1 kill-tasks 1
#   experiments/e5-aws/e5_run.sh F1h kill-tasks 1 --mode freeze
#   experiments/e5-aws/e5_run.sh F4 reboot-redis
#
# The first argument is the label (the run is results/local/E5-<label>-<time>/ and the
# fault is logged under the same label in results/local/faults.csv); the rest go to
# ./setup.sh fault. The fault goes in FAULT_AFTER seconds after the spike starts, so the
# analysis has a full minute at peak load before it.
#
# Exits 0 when the check ran and passed, 1 when it found a correctness problem (check.json
# is kept), and 1 without a check.json when the run broke (no results, or the fault failed).
set -euo pipefail
cd "$(dirname "$0")/../.."

label="$1"; shift
PEAK="${PEAK:-870}"           # ~75% of the 4-task spread max from E1 (1164 req/s)
HOLD="${HOLD:-360}"           # spike length: room for the fault and the recovery
FAULT_AFTER="${FAULT_AFTER:-90}"
CLINICS="${CLINICS:-1000}"    # 100k slots, like the E1 4-task spread runs

utc() { date -u +%FT%TZ; }
latest() { ls -d results/local/E5-"$label"-2*/ 2>/dev/null | tail -1 || true; }

before="$(latest)"
./setup.sh seed --clinics "$CLINICS" --slots-per-type 50

log=.clinic/logs/loadtest.log
NO_COLOR=1 ./setup.sh loadtest --name "E5-$label" --shape spike --workload spread \
  -e SPIKE_PEAK="$PEAK" -e SPIKE_HOLD="$HOLD" &
lt=$!

# The wizard recreates loadtest.log when the test starts, so a spike line without a fade
# line is this run's spike (the previous run's log has both, an E1 log has neither).
fault_rc=0
until grep -q 'stage=spike' "$log" 2>/dev/null && ! grep -q 'stage=fade' "$log"; do
  if ! kill -0 "$lt" 2>/dev/null; then
    echo "$(utc) the load test ended before the spike; no fault injected" >&2
    fault_rc=1
    break
  fi
  sleep 2
done
if [ "$fault_rc" -eq 0 ]; then
  echo "$(utc) spike started; injecting $label in ${FAULT_AFTER}s"
  sleep "$FAULT_AFTER"
  NO_COLOR=1 ./setup.sh fault "$@" --label "$label" || fault_rc=$?
fi

wait "$lt" || echo "loadtest exited non-zero; checking the table anyway"

run="$(latest)"
if [ -z "$run" ] || [ "$run" = "$before" ]; then
  echo "no new results folder for E5-$label" >&2
  exit 1
fi
run="${run%/}"
if [ "$fault_rc" -ne 0 ]; then
  echo "$(utc) the fault was not injected properly (exit $fault_rc): $run is not a valid E5 run" >&2
  exit 1
fi
go run ./src/check -table clinic-slots "$run"
