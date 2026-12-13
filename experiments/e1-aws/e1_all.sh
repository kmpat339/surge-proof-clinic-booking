#!/usr/bin/env bash
# All of E1: 1, 2, 4 and 8 booking tasks x spread and concentrated x 3 runs, then the
# analysis. Each run is experiments/e1-aws/e1_run.sh (seed, step test, check).
#
#   experiments/e1-aws/e1_all.sh                              # everything, 3 runs each
#   RUNS=1 WORKLOADS=spread experiments/e1-aws/e1_all.sh       # just the scale-out curve
#
# Unattended (overnight), in the background with a log:
#   nohup systemd-inhibit --what=sleep:idle:handle-lid-switch experiments/e1-aws/e1_all.sh \
#     > results/local/e1_all.log 2>&1 &
#
# It runs in rounds: run 1 of every setting, then run 2 of every setting, then run 3, so
# if it is stopped early there is still a complete 1/2/4/8 curve for each workload.
#
# It resumes: a run counts as done when its folder in results/local has a check.json,
# so finished runs are never repeated. A folder without check.json is a run that broke
# partway; it is moved to results/local/incomplete/ so the analysis ignores it, and that
# run is done again (up to 3 tries in a row, then the script stops).
#
# When the AWS credentials expire or the Learner Lab session ends (every 4 hours) it
# waits, checking every 2 minutes, and carries on once ./setup.sh creds has saved new ones.
# A load test already running when the session ends waits too: the wizard keeps retrying
# and finishes the run once the credentials are back.
set -euo pipefail
cd "$(dirname "$0")/../.."

RUNS="${RUNS:-3}"
TASKS=(1 2 4 8)
read -r -a WORKLOADS <<<"${WORKLOADS:-spread conc}"
TRIES=3

utc() { date -u +%FT%TZ; }

# one copy at a time: two would reseed the same table under each other
mkdir -p .clinic
exec 9>.clinic/e1_all.lock
flock -n 9 || { echo "e1_all.sh is already running" >&2; exit 1; }

done_runs() { # <tasks> <workload> -> finished runs
  local c=0 d
  for d in results/local/E1-"$1"tasks-"$2"-*/; do
    [ -f "$d/check.json" ] && c=$((c + 1))
  done
  echo "$c"
}

left_runs() { # <tasks> <workload> -> runs still to do
  local d; d=$(done_runs "$1" "$2")
  echo $((d >= RUNS ? 0 : RUNS - d))
}

move_unfinished() {
  local d
  for d in results/local/E1-*/; do
    if [ -d "$d" ] && [ ! -f "$d/check.json" ]; then
      mkdir -p results/local/incomplete
      mv "$d" results/local/incomplete/
      echo "$(utc) moved unfinished run $(basename "$d") to results/local/incomplete/"
    fi
  done
}

# A real read, not sts get-caller-identity: when a Learner Lab session ends, sts still
# answers but every other call is denied (the voc-cancel-cred policy).
creds_ok() {
  aws dynamodb describe-table --table-name clinic-slots --query Table.TableStatus --output text >/dev/null 2>&1
}

wait_for_creds() {
  local waited=0
  until creds_ok; do
    if [ $((waited % 600)) -eq 0 ]; then
      echo "$(utc) WAITING FOR CREDENTIALS: AWS credentials expired or missing. Run ./setup.sh creds; this script carries on by itself."
    fi
    sleep 120
    waited=$((waited + 120))
  done
  [ "$waited" -eq 0 ] || echo "$(utc) credentials are back, continuing"
}

current_tasks=""
set_tasks() { # <n>, only when it changes
  [ "$current_tasks" = "$1" ] && return
  wait_for_creds
  NO_COLOR=1 ./setup.sh tasks "$1"
  current_tasks="$1"
}

move_unfinished

echo "$(utc) E1 plan ($RUNS runs each, workloads: ${WORKLOADS[*]}):"
total=0
for n in "${TASKS[@]}"; do
  for w in "${WORKLOADS[@]}"; do
    l=$(left_runs "$n" "$w")
    total=$((total + l))
    printf '  %s tasks %-6s  %s done, %s to go\n' "$n" "$w" "$(done_runs "$n" "$w")" "$l"
  done
done
echo "  $total runs to go"

for round in $(seq 1 "$RUNS"); do
  for n in "${TASKS[@]}"; do
    for w in "${WORKLOADS[@]}"; do
      tries=0
      while [ "$(done_runs "$n" "$w")" -lt "$round" ]; do
        if [ "$tries" -ge "$TRIES" ]; then
          echo "$(utc) RUN FAILED $TRIES TIMES IN A ROW: E1 $n tasks $w. Stopping; the log above shows why." >&2
          exit 1
        fi
        tries=$((tries + 1))
        set_tasks "$n"
        wait_for_creds
        echo
        echo "$(utc) === E1 $n tasks $w: run $round of $RUNS (try $tries)"
        if experiments/e1-aws/e1_run.sh "$n" "$w"; then
          echo "$(utc) === done: E1 $n tasks $w run $round"
          continue
        fi
        newest="$(ls -d results/local/E1-"${n}"tasks-"$w"-* 2>/dev/null | tail -1 || true)"
        if [ -n "$newest" ] && [ -f "$newest/check.json" ]; then
          # the check ran and found a double-booking or a lost booking: that is a result, keep it
          echo "$(utc) !!! CORRECTNESS FAILURE in $newest (see its check.json); kept, continuing"
        else
          echo "$(utc) run failed before it was checked; retrying in 60 s"
          move_unfinished
          current_tasks="" # set the task count again: a failed run may have left it changed
          sleep 60
        fi
      done
    done
  done
done

echo
echo "$(utc) === ALL E1 RUNS DONE"
python3 experiments/e1-aws/e1_analysis.py
echo "$(utc) === E1 ANALYSIS DONE: results/e1/"
