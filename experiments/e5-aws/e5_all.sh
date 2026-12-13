#!/usr/bin/env bash
# All of E5: every fault during a spike on 4 booking tasks, then the analysis. Each run is
# experiments/e5-aws/e5_run.sh (seed, spike test, fault mid-spike, check).
#
#   experiments/e5-aws/e5_all.sh              # 1 run of each fault
#   RUNS=3 experiments/e5-aws/e5_all.sh       # 3 runs each, as in the proposal
#
# Unattended, in the background with a log:
#   nohup systemd-inhibit --what=sleep:idle:handle-lid-switch experiments/e5-aws/e5_all.sh \
#     > results/local/e5_all.log 2>&1 &
#
# The faults run in an order that needs few redeploys: the 30 s health check ones first,
# then the 10 s hung-server run, then F3 with autoscaling on, then the Redis reboot again
# with the slot-list cache on (F4 runs with the cache off, the service default, so Redis
# isn't on the booking path there; F4-cache is the run where losing Redis can matter).
#
# It resumes like e1_all.sh: a run counts as done when its folder has a check.json; a
# folder without one is moved to results/local/incomplete/ and the run is done again (3
# tries in a row, then it stops). It waits for new credentials when the session ends.
set -euo pipefail
cd "$(dirname "$0")/../.."

RUNS="${RUNS:-1}"
TRIES=3
TASKS=4

# label | health check interval | autoscaling | cache TTL ms (0 = off) | fault arguments
PLAN=(
  "F1|30|false|0|kill-tasks 1"
  "F2|30|false|0|kill-tasks 2"
  "F1h|30|false|0|kill-tasks 1 --mode freeze"
  "F4|30|false|0|reboot-redis"
  "F1h-10s|10|false|0|kill-tasks 1 --mode freeze"
  "F3|30|true|0|kill-tasks 2"
  "F4-cache|30|false|10000|reboot-redis"
)

utc() { date -u +%FT%TZ; }

mkdir -p .clinic
exec 9>.clinic/e5_all.lock
flock -n 9 || { echo "e5_all.sh is already running" >&2; exit 1; }

# E5-<label>-2*: the timestamp starts with 2, so F1 doesn't count F1h runs, nor F1h F1h-10s
done_runs() { # <label> -> finished runs
  local c=0 d
  for d in results/local/E5-"$1"-2*/; do
    [ -f "$d/check.json" ] && c=$((c + 1))
  done
  echo "$c"
}

move_unfinished() {
  local d
  for d in results/local/E5-*/; do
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

setting() { # <name> <default> -> the saved value
  jq -r --arg k "$1" --arg d "$2" '.[$k] // $d | tostring' infra/terraform/clinic.auto.tfvars.json 2>/dev/null || echo "$2"
}

# redeploy only when the health check, autoscaling or cache setting has to change
configure() { # <health check interval> <autoscaling> <cache TTL ms>
  if [ "$(setting health_check_interval 30)" = "$1" ] && [ "$(setting autoscaling_enabled false)" = "$2" ] &&
    [ "$(setting cache_ttl_ms 0)" = "$3" ]; then
    return
  fi
  wait_for_creds
  echo "$(utc) === redeploying: health_check_interval=$1 autoscaling_enabled=$2 cache_ttl_ms=$3"
  NO_COLOR=1 ./setup.sh deploy --yes --set health_check_interval="$1" --set autoscaling_enabled="$2" \
    --set cache_ttl_ms="$3" --set autoscaling_min="$TASKS" --set desired_count="$TASKS"
}

move_unfinished

echo "$(utc) E5 plan ($RUNS run(s) of each fault, $TASKS booking tasks, spike peak ${PEAK:-870} users):"
total=0
for p in "${PLAN[@]}"; do
  IFS='|' read -r label hc as ttl args <<<"$p"
  d=$(done_runs "$label")
  l=$((d >= RUNS ? 0 : RUNS - d))
  total=$((total + l))
  printf '  %-8s %-28s health check %2ss  autoscaling %-5s  cache %5s ms  %s done, %s to go\n' "$label" "$args" "$hc" "$as" "$ttl" "$d" "$l"
done
echo "  $total runs to go"

for round in $(seq 1 "$RUNS"); do
  for p in "${PLAN[@]}"; do
    IFS='|' read -r label hc as ttl args <<<"$p"
    tries=0
    while [ "$(done_runs "$label")" -lt "$round" ]; do
      if [ "$tries" -ge "$TRIES" ]; then
        echo "$(utc) RUN FAILED $TRIES TIMES IN A ROW: E5 $label. Stopping; the log above shows why." >&2
        exit 1
      fi
      tries=$((tries + 1))
      configure "$hc" "$as" "$ttl"
      wait_for_creds
      # back to 4 healthy tasks (the last fault's replacements, or autoscaling, may differ)
      NO_COLOR=1 ./setup.sh tasks "$TASKS"
      echo
      echo "$(utc) === E5 $label ($args): run $round of $RUNS (try $tries)"
      # shellcheck disable=SC2086 # args is a word list on purpose
      if experiments/e5-aws/e5_run.sh "$label" $args; then
        echo "$(utc) === done: E5 $label run $round"
        continue
      fi
      newest="$(ls -d results/local/E5-"$label"-2*/ 2>/dev/null | tail -1 || true)"
      if [ -n "$newest" ] && [ -f "$newest/check.json" ]; then
        echo "$(utc) !!! CORRECTNESS FAILURE in $newest (see its check.json); kept, continuing"
      else
        echo "$(utc) run failed before it was checked; retrying in 60 s"
        move_unfinished
        sleep 60
      fi
    done
  done
done

echo
echo "$(utc) === ALL E5 RUNS DONE"
python3 experiments/e5-aws/e5_analysis.py
echo "$(utc) === E5 ANALYSIS DONE: results/e5/"
