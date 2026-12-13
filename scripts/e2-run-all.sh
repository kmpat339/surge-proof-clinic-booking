#!/usr/bin/env bash
# Runs experiment E2 (double-booking under contention) on the deployed AWS stack.
# Runs on the laptop; every step goes through ./setup.sh, so the load test
# itself runs inside AWS.
#
#   scripts/e2-run-all.sh rush naive 1    # one approach + server count: 4 slot counts x 3 repeats
#   scripts/e2-run-all.sh rush lock 4
#   scripts/e2-run-all.sh step            # conditional, 4 servers: max holds/s at 1 and 1,000 slots
#   scripts/e2-run-all.sh metrics         # fill in CloudWatch numbers for runs that don't have them yet
#
# Each rush run: seed -> rush (Locust in AWS) -> check (history log + table) -> one
# row in results/e2/summary.csv. A run already in the summary is skipped, so the
# same command picks up where it stopped (e.g. after the Learner Lab keys expired).
# Every run starts and ends in its own clock minutes (nothing else writes to the
# table in them), so CloudWatch's 1-minute numbers belong to that run alone: DynamoDB
# failed conditional writes, write units, throttles, and booking-server CPU go to
# results/e2/metrics.csv a few minutes after each group (CloudWatch reports late).
# Change the crowd with PEAK=500 scripts/e2-run-all.sh rush ...  (default 200).
# Needs go, jq, the aws cli, and a deployed stack (./setup.sh deploy).
set -euo pipefail

cd "$(dirname "$0")/.."      # repo root, so ./setup.sh and go run ./src/check work
OUT="${OUT:-results/e2}"     # tracked in git: the numbers the report uses
                             # trial run elsewhere: OUT=results/e2-trial SLOT_COUNTS=1 REPS=1
LOG=results/local/e2-run-all.log
PEAK="${PEAK:-200}"          # patients in the rush
SLOT_COUNTS="${SLOT_COUNTS:-1 10 100 1000}"
REPS="${REPS:-3}"
export AWS_REGION="${AWS_REGION:-us-east-1}"   # for the check's table lookup
LOADTEST_LIMIT="${LOADTEST_LIMIT:-900}"        # seconds; a rush takes ~2-7 min end to end
CHECK=.clinic/bin/e2-check                     # the check, built once per run of this script
mkdir -p "$OUT" results/local .clinic/bin

# say MSG: print a timestamped line and keep it in the log. Goes to stderr, so it
# never mixes into a function's captured output (loadtest's folder path)
say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG" >&2; }
die() { say "STOP: $*"; exit 1; }

# setup ARGS: run ./setup.sh with its output also in the log. Piping through tee
# makes ./setup.sh print plain lines instead of its full-screen view.
setup() { ./setup.sh "$@" 2>&1 | tee -a "$LOG"; }

# keys_ok: stop with a clear message when this laptop's AWS keys have expired.
# Restarting the Learner Lab timer does NOT renew them: paste the new block each time
keys_ok() {
  aws sts get-caller-identity >/dev/null 2>&1 ||
    die "AWS keys expired: paste new ones with ./setup.sh creds, then rerun the same command (finished runs are skipped)"
}

# deploy MODE TASKS: switch the booking service to this hold mode and task count.
# --fast replaces all tasks at once, --yes skips the "apply?" question
deploy() {
  keys_ok
  say "deploy: hold_mode=$1, $2 task(s)"
  # up to 3 tries: a network blip (e.g. Docker Hub resetting the connection) shouldn't end the night
  local try
  for try in 1 2 3; do
    if setup deploy --set hold_mode="$1" --set desired_count="$2" --set autoscaling_enabled=false --yes --fast; then
      return 0
    fi
    say "deploy try $try failed, waiting 30 s"
    sleep 30
  done
  die "deploy failed 3 times (see $LOG)"
}

# seed SLOTS: wipe the table and leave exactly SLOTS open covid-vaccine slots at clinic-1,
# the clinic and type the concentrated workload rushes
seed() {
  setup seed --clinics 1 --types covid-vaccine --slots-per-type "$1" || die "seed failed"
}

# run_loadtest NAME ARGS: one ./setup.sh loadtest with a time limit. Over the limit it
# gets SIGTERM, which ./setup.sh handles like Ctrl-C: it stops its AWS task itself
# (SIGINT would be ignored: background jobs in a script ignore it).
# Returns setup's exit code, or 124 when it ran over the limit
run_loadtest() {
  local name=$1; shift
  # in the background so we can watch the clock; output still goes to the log and screen
  ./setup.sh loadtest --name "$name" "$@" > >(tee -a "$LOG" >&2) 2>&1 &
  local pid=$! waited=0
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$waited" -ge "$LOADTEST_LIMIT" ]; then
      say "loadtest $name ran over ${LOADTEST_LIMIT}s, stopping it"
      kill -TERM "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null || true
      return 124
    fi
    sleep 5
    waited=$((waited + 5))
  done
  wait "$pid"   # its exit code
}

# fresh_run NAME SLOTS ARGS: one attempt from a clean start: seed the table, wait for
# a fresh clock minute, run the load test (with its time limit), then print the results
# folder THIS attempt made (newer than a marker file), or nothing if it made none.
# Reads and sets the caller's $quiet (bash locals are seen by called functions).
# seed's output goes to stderr so it never mixes into the printed folder path
fresh_run() {
  local name=$1 slots=$2; shift 2
  local mark rc=0
  keys_ok
  wait_until "$quiet"           # the last run's (or failed attempt's) final minute is over
  seed "$slots" >&2
  wait_until "$(next_minute)"   # and the seed's minute is over before the load starts
  mark=$(mktemp)
  run_loadtest "$name" "$@" || rc=$?
  [ "$rc" -eq 0 ] || say "loadtest $name exited $rc (124 = ran over the time limit)"
  # only a folder created after the marker: never an older run with the same name
  find results/local -maxdepth 1 -type d -name "$name-*" -newer "$mark" | sort | tail -1
  rm -f "$mark"
}

# loadtest NAME SLOTS ARGS: up to 3 fresh attempts (seed + new minute + load test each),
# then print the results folder. Locust exits non-zero when requests fail but the
# results are still downloaded, so only an attempt with no results folder is retried
loadtest() {
  local name=$1 slots=$2; shift 2
  local dir try
  for try in 1 2 3; do
    dir=$(fresh_run "$name" "$slots" "$@")
    if [ -n "$dir" ] && [ -d "$dir/history" ]; then
      echo "$dir"
      return 0
    fi
    say "no results for $name (try $try of 3)"
    quiet=$(next_minute)   # the failed attempt may have written: start over in a fresh minute
  done
  die "no results folder for $name after 3 tries"
}

# hold_stats DIR: the POST /holds row of locust_stats.csv as
# "requests,failures,req/s,p50,p95,p99" (columns 3, 4, 10, 12, 17, 19)
hold_stats() {
  awk -F, '$2 == "POST /holds" { print $3","$4","$10","$12","$17","$19 }' "$1/locust_stats.csv"
}

# tf_out NAME: one output of the deployed stack (table, cluster, service names)
tf_out() { terraform -chdir=infra/terraform output -raw "$1"; }

# wait_until EPOCH: sleep until the clock reaches EPOCH (unix seconds)
wait_until() {
  local now; now=$(date +%s)
  if [ "$1" -gt "$now" ]; then sleep $(( $1 - now )); fi
}

# next_minute [EPOCH]: unix time of the full minute after EPOCH (default: now)
next_minute() { local t=${1:-$(date +%s)}; echo $(( (t / 60 + 1) * 60 )); }

# run_window DIR: "start,end" in unix seconds, Locust's first and last stats line
run_window() {
  local h="$1/locust_stats_history.csv"
  echo "$(awk -F, 'NR==2 {print $1; exit}' "$h"),$(tail -1 "$h" | cut -d, -f1)"
}

# iso EPOCH: the time as 2026-12-12T15:04:00Z (macOS date -r, Linux date -d)
iso() { date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

# cw NAMESPACE METRIC STAT START END DIMENSION...: one CloudWatch number over the
# minutes START..END. Sum adds the minutes up, Maximum takes the highest, Average
# averages them. No data points (nothing happened) prints 0
cw() {
  local ns=$1 metric=$2 stat=$3 start=$4 end=$5; shift 5
  aws cloudwatch get-metric-statistics --namespace "$ns" --metric-name "$metric" --statistics "$stat" \
    --dimensions "$@" --start-time "$(iso "$start")" --end-time "$(iso "$end")" --period 60 --output json |
    jq -r --arg s "$stat" '[.Datapoints[][$s]] |
      if length == 0 then 0 elif $s == "Sum" then add elif $s == "Maximum" then max else add / length end'
}

# metrics: CloudWatch numbers for every run in summary.csv and step.csv that isn't in
# metrics.csv yet. Skips runs that ended under 3 minutes ago (CloudWatch is late)
metrics() {
  local table cluster service f start end run from to ccf wcu thr cpua cpum v
  keys_ok
  table=$(tf_out table_name); cluster=$(tf_out cluster_name); service=$(tf_out service_name)
  [ -f "$OUT/metrics.csv" ] || echo "run,conditional_check_failed,write_units,write_throttles,cpu_avg_pct,cpu_max_pct" > "$OUT/metrics.csv"
  for f in "$OUT/summary.csv" "$OUT"/step*.csv; do
    [ -f "$f" ] || continue
    # the last three columns of every row are run_start, run_end, run
    awk -F, 'NR > 1 { print $(NF-2), $(NF-1), $NF }' "$f" | while read -r start end run; do
      if grep -q "^$run," "$OUT/metrics.csv"; then continue; fi
      if [ $(( $(date +%s) - end )) -lt 180 ]; then say "metrics for $run: too fresh, run '$0 metrics' later"; continue; fi
      from=$(( start / 60 * 60 )); to=$(next_minute "$end")   # whole minutes around the run
      # each number in its own variable, so a failed CloudWatch call is caught here
      # instead of saving an empty row that would never be fetched again
      if ! { ccf=$(cw AWS/DynamoDB ConditionalCheckFailedRequests Sum $from $to Name=TableName,Value="$table") &&
        wcu=$(cw AWS/DynamoDB ConsumedWriteCapacityUnits Sum $from $to Name=TableName,Value="$table") &&
        thr=$(cw AWS/DynamoDB WriteThrottleEvents Sum $from $to Name=TableName,Value="$table") &&
        cpua=$(cw AWS/ECS CPUUtilization Average $from $to Name=ClusterName,Value="$cluster" Name=ServiceName,Value="$service") &&
        cpum=$(cw AWS/ECS CPUUtilization Maximum $from $to Name=ClusterName,Value="$cluster" Name=ServiceName,Value="$service"); }; then
        say "metrics for $run: a CloudWatch call failed, not saved (run '$0 metrics' again)"
        continue
      fi
      for v in "$ccf" "$wcu" "$thr" "$cpua" "$cpum"; do
        [[ "$v" =~ ^[0-9]+(\.[0-9]+)?$ ]] || { say "metrics for $run: got '$v', not a number, not saved"; continue 2; }
      done
      echo "$run,$ccf,$wcu,$thr,$cpua,$cpum" >> "$OUT/metrics.csv"
      say "metrics saved for $run"
    done
  done
}

# fetch_metrics: wait until CloudWatch has the last run, then fill metrics.csv
fetch_metrics() {
  say "waiting 3 minutes for CloudWatch to catch up"
  sleep 180
  metrics
}

# rush MODE TASKS: all slot counts x repeats for one approach and server count
rush() {
  local mode=$1 tasks=$2 table
  case "$mode" in naive|lock|conditional) ;; *) die "mode must be naive, lock or conditional" ;; esac
  table=$(tf_out table_name)
  go build -o "$CHECK" ./src/check || die "can't build the check (src/check)"

  [ -f "$OUT/summary.csv" ] || echo "approach,servers,slots,rep,peak,hold_ok,slots_double_held,extra_winners,double_booked_slots,lost_bookings,check_exit,hold_requests,hold_failures,holds_per_s,p50_ms,p95_ms,p99_ms,error_pct,run_start,run_end,run" > "$OUT/summary.csv"
  deploy "$mode" "$tasks"
  local quiet=0   # the next run may only start writing after this time (the end of the last run's minute)

  for slots in $SLOT_COUNTS; do
    for rep in $(seq 1 "$REPS"); do
      if grep -q "^$mode,$tasks,$slots,$rep,$PEAK," "$OUT/summary.csv"; then
        say "skip $mode / $tasks srv / $slots slots / rep $rep / $PEAK patients (already in summary)"
        continue
      fi
      # the crowd size is in the name, so runs with another PEAK never share a folder name
      local name="E2-$mode-${tasks}srv-${slots}slots-p${PEAK}-r$rep" dir code
      say "run $name"

      # the rush: nobody before the spike (BASE=0), then PEAK patients arrive almost
      # at once (RATE 1000/s), no pauses, and nearly every action is a hold
      # (MIX = browse,hold,confirm,release; a patient with a hold always confirms).
      # SKIP_BROWSE=1: no slot list first, every patient goes straight to a hold
      dir=$(loadtest "$name" "$slots" --shape spike --workload concentrated \
        -e SPIKE_BASE=0 -e SPIKE_AT=2 -e SPIKE_PEAK="$PEAK" -e SPIKE_RATE=1000 \
        -e SPIKE_HOLD=10 -e SPIKE_FADE=1 -e THINK_MIN=0 -e THINK_MAX=0 -e MIX=1,99,1,0 -e SKIP_BROWSE=1)

      # check before the next seed wipes the table: 0 = fine, 1 = real double-booking
      # or lost booking (a result for naive, not a script error), 2 = check broke.
      # The built binary, not go run: go run reports every failure as exit 1
      code=0
      "$CHECK" -table "$table" "$dir" 2>&1 | tee -a "$LOG" || code=$?
      [ "$code" -le 1 ] || die "check couldn't run on $dir"

      # one summary row: correctness from check.json, speed from Locust
      local c s
      c=$(jq -r '[.hold_outcomes.ok // 0, .double_held_slots, .extra_winners, .double_booked_slots, (.lost_bookings // [] | length)] | join(",")' "$dir/check.json")
      s=$(hold_stats "$dir")
      [ -n "$s" ] || die "no POST /holds row in $dir/locust_stats.csv"
      local err win
      err=$(echo "$s" | awk -F, '{ printf "%.3f", ($1 > 0 ? 100 * $2 / $1 : 0) }')
      win=$(run_window "$dir")
      quiet=$(next_minute "${win#*,}")   # ${win#*,} = the end time (text after the comma)
      echo "$mode,$tasks,$slots,$rep,$PEAK,$c,$code,$s,$err,$win,$(basename "$dir")" >> "$OUT/summary.csv"
      say "saved: $mode,$tasks,$slots,$rep -> $c (check exit $code)"
    done
  done
  fetch_metrics
}

# step: conditional on 4 servers, 10 more patients every minute until p95 > 500 ms or
# errors > 1% (Locust's step shape stops there). Once with 1 slot (every write on one
# DynamoDB item) and once with 1,000, to see if one popular slot lowers the max
# Finer rerun on one slot (start at 1 patient, add 1 a minute), saved separately:
#   STEP_SLOTS=1 STEP_START=1 STEP_ADD=1 STEP_CSV=results/e2/step-fine.csv STEP_TAG=-fine scripts/e2-run-all.sh step
step() {
  local slots_list="${STEP_SLOTS:-1 1000}" csv="${STEP_CSV:-$OUT/step.csv}" tag="${STEP_TAG:-}"
  [ -f "$csv" ] || echo "slots,max_users,max_req_per_s,p95_ms,error_pct,stopped_by_slo,run_start,run_end,run" > "$csv"
  deploy conditional 4
  local quiet=0
  # a step test adds 10 patients a minute until it gets too slow, so it can run far
  # past the rush's 15-minute limit (the 1,000-slot one took ~20 min). bash's local is
  # seen by the functions this one calls, so run_loadtest uses this limit here
  local LOADTEST_LIMIT="${STEP_LIMIT:-3600}"
  for slots in $slots_list; do
    if grep -q "^$slots," "$csv"; then
      say "skip step test with $slots slots (already in $csv)"
      continue
    fi
    local name="E2-step-conditional-4srv-${slots}slots$tag" dir
    say "run $name"
    dir=$(loadtest "$name" "$slots" --shape step --workload concentrated \
      -e STEP_START="${STEP_START:-10}" -e STEP_ADD="${STEP_ADD:-10}" \
      -e THINK_MIN=0 -e THINK_MAX=0 -e MIX=1,99,1,0 -e SKIP_BROWSE=1)
    [ -f "$dir/summary.json" ] || die "no summary.json in $dir"
    local win
    win=$(run_window "$dir")
    quiet=$(next_minute "${win#*,}")
    jq -r --arg s "$slots" --arg win "$win" --arg run "$(basename "$dir")" \
      '[$s, .max_sustainable.users, .max_sustainable.rps, .max_sustainable.p95_ms, .max_sustainable.error_pct, .stopped_by_slo, $win, $run] | map(tostring) | join(",")' \
      "$dir/summary.json" >> "$csv"
    say "saved step test, $slots slots"
  done
  fetch_metrics
}

case "${1:-}" in
  rush) [ $# -eq 3 ] || die "usage: $0 rush naive|lock|conditional 1|4"; rush "$2" "$3" ;;
  step) step ;;
  metrics) metrics ;;
  *) die "usage: $0 rush naive|lock|conditional 1|4   or   $0 step   or   $0 metrics" ;;
esac
say "done"
