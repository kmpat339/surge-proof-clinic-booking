#!/usr/bin/env bash
# Runs experiment E2 (double-booking under contention) on the deployed AWS stack.
# Runs on the laptop; every step goes through ./setup.sh, so the load test
# itself runs inside AWS.
#
#   scripts/e2-run-all.sh rush naive 1    # one approach + server count: 4 slot counts x 3 repeats
#   scripts/e2-run-all.sh rush lock 4
#   scripts/e2-run-all.sh step            # conditional, 4 servers: max holds/s at 1 and 1,000 slots
#
# Each rush run: seed -> rush (Locust in AWS) -> check (history log + table) -> one
# row in results/e2/summary.csv. A run already in the summary is skipped, so the
# same command picks up where it stopped (e.g. after the Learner Lab keys expired).
# Change the crowd with PEAK=500 scripts/e2-run-all.sh rush ...  (default 200).
# Needs go, jq, and a deployed stack (./setup.sh deploy).
set -euo pipefail

cd "$(dirname "$0")/.."      # repo root, so ./setup.sh and go run ./src/check work
OUT="${OUT:-results/e2}"     # tracked in git: the numbers the report uses
                             # trial run elsewhere: OUT=results/e2-trial SLOT_COUNTS=1 REPS=1
LOG=results/local/e2-run-all.log
PEAK="${PEAK:-200}"          # patients in the rush
SLOT_COUNTS="${SLOT_COUNTS:-1 10 100 1000}"
REPS="${REPS:-3}"
export AWS_REGION="${AWS_REGION:-us-east-1}"   # for the check's table lookup
mkdir -p "$OUT" results/local

# say MSG: print a timestamped line and keep it in the log. Goes to stderr, so it
# never mixes into a function's captured output (loadtest's folder path)
say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG" >&2; }
die() { say "STOP: $*"; exit 1; }

# setup ARGS: run ./setup.sh with its output also in the log. Piping through tee
# makes ./setup.sh print plain lines instead of its full-screen view.
setup() { ./setup.sh "$@" 2>&1 | tee -a "$LOG"; }

# deploy MODE TASKS: switch the booking service to this hold mode and task count.
# --fast replaces all tasks at once, --yes skips the "apply?" question
deploy() {
  say "deploy: hold_mode=$1, $2 task(s)"
  setup deploy --set hold_mode="$1" --set desired_count="$2" --set autoscaling_enabled=false --yes --fast \
    || die "deploy failed (see $LOG)"
}

# seed SLOTS: wipe the table and leave exactly SLOTS open covid-vaccine slots at clinic-1,
# the clinic and type the concentrated workload rushes
seed() {
  setup seed --clinics 1 --types covid-vaccine --slots-per-type "$1" || die "seed failed"
}

# loadtest NAME ARGS: run Locust in AWS, then print the folder its results landed in.
# Locust exits non-zero when requests fail; the results are still downloaded, so
# only a missing folder stops the script
loadtest() {
  local name=$1; shift
  setup loadtest --name "$name" "$@" >&2 || say "loadtest $name exited non-zero, using its results anyway"
  local dir
  dir=$(ls -td results/local/"$name"-*/ 2>/dev/null | head -1)   # newest folder for this name
  [ -n "$dir" ] && [ -d "$dir/history" ] || die "no results folder for $name"
  echo "${dir%/}"
}

# hold_stats DIR: the POST /holds row of locust_stats.csv as
# "requests,failures,req/s,p50,p95,p99" (columns 3, 4, 10, 12, 17, 19)
hold_stats() {
  awk -F, '$2 == "POST /holds" { print $3","$4","$10","$12","$17","$19 }' "$1/locust_stats.csv"
}

# rush MODE TASKS: all slot counts x repeats for one approach and server count
rush() {
  local mode=$1 tasks=$2 table
  case "$mode" in naive|lock|conditional) ;; *) die "mode must be naive, lock or conditional" ;; esac
  table=$(terraform -chdir=infra/terraform output -raw table_name)

  [ -f "$OUT/summary.csv" ] || echo "approach,servers,slots,rep,peak,hold_ok,slots_double_held,extra_winners,double_booked_slots,lost_bookings,check_exit,hold_requests,hold_failures,holds_per_s,p50_ms,p95_ms,p99_ms,error_pct,run" > "$OUT/summary.csv"
  deploy "$mode" "$tasks"

  for slots in $SLOT_COUNTS; do
    for rep in $(seq 1 "$REPS"); do
      if grep -q "^$mode,$tasks,$slots,$rep,$PEAK," "$OUT/summary.csv"; then
        say "skip $mode / $tasks srv / $slots slots / rep $rep / $PEAK patients (already in summary)"
        continue
      fi
      local name="E2-$mode-${tasks}srv-${slots}slots-r$rep" dir code
      say "run $name"
      seed "$slots"

      # the rush: nobody before the spike (BASE=0), then PEAK patients arrive almost
      # at once (RATE 1000/s), no pauses, and nearly every action is a hold
      # (MIX = browse,hold,confirm,release; a patient with a hold always confirms)
      dir=$(loadtest "$name" --shape spike --workload concentrated \
        -e SPIKE_BASE=0 -e SPIKE_AT=2 -e SPIKE_PEAK="$PEAK" -e SPIKE_RATE=1000 \
        -e SPIKE_HOLD=10 -e SPIKE_FADE=1 -e THINK_MIN=0 -e THINK_MAX=0 -e MIX=1,99,1,0)

      # check before the next seed wipes the table: 0 = fine, 1 = real double-booking
      # or lost booking (a result for naive, not a script error), 2 = check broke
      code=0
      go run ./src/check -table "$table" "$dir" 2>&1 | tee -a "$LOG" || code=$?
      [ "$code" -le 1 ] || die "check couldn't run on $dir"

      # one summary row: correctness from check.json, speed from Locust
      local c s
      c=$(jq -r '[.hold_outcomes.ok // 0, .double_held_slots, .extra_winners, .double_booked_slots, (.lost_bookings // [] | length)] | join(",")' "$dir/check.json")
      s=$(hold_stats "$dir")
      [ -n "$s" ] || die "no POST /holds row in $dir/locust_stats.csv"
      local err
      err=$(echo "$s" | awk -F, '{ printf "%.3f", ($1 > 0 ? 100 * $2 / $1 : 0) }')
      echo "$mode,$tasks,$slots,$rep,$PEAK,$c,$code,$s,$err,$(basename "$dir")" >> "$OUT/summary.csv"
      say "saved: $mode,$tasks,$slots,$rep -> $c (check exit $code)"
    done
  done
}

# step: conditional on 4 servers, 10 more patients every minute until p95 > 500 ms or
# errors > 1% (Locust's step shape stops there). Once with 1 slot (every write on one
# DynamoDB item) and once with 1,000, to see if one popular slot lowers the max
step() {
  [ -f "$OUT/step.csv" ] || echo "slots,max_users,max_req_per_s,p95_ms,error_pct,stopped_by_slo,run" > "$OUT/step.csv"
  deploy conditional 4
  for slots in 1 1000; do
    if grep -q "^$slots," "$OUT/step.csv"; then
      say "skip step test with $slots slots (already in step.csv)"
      continue
    fi
    local name="E2-step-conditional-4srv-${slots}slots" dir
    say "run $name"
    seed "$slots"
    dir=$(loadtest "$name" --shape step --workload concentrated \
      -e THINK_MIN=0 -e THINK_MAX=0 -e MIX=1,99,1,0)
    [ -f "$dir/summary.json" ] || die "no summary.json in $dir"
    jq -r --arg s "$slots" --arg run "$(basename "$dir")" \
      '[$s, .max_sustainable.users, .max_sustainable.rps, .max_sustainable.p95_ms, .max_sustainable.error_pct, .stopped_by_slo, $run] | map(tostring) | join(",")' \
      "$dir/summary.json" >> "$OUT/step.csv"
    say "saved step test, $slots slots"
  done
}

case "${1:-}" in
  rush) [ $# -eq 3 ] || die "usage: $0 rush naive|lock|conditional 1|4"; rush "$2" "$3" ;;
  step) step ;;
  *) die "usage: $0 rush naive|lock|conditional 1|4   or   $0 step" ;;
esac
say "done"
