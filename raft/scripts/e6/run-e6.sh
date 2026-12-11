#!/usr/bin/env bash
# The E6 matrix. Runs ON a load generator instance (it has `lg`, RAFT_NODES,
# TABLE_NAME and RESULTS_BUCKET from Terraform). Every run writes a JSON report
# (and a history for raftcheck where it matters) under /results/<stamp>/,
# which is then copied to S3. Start it with remote-run.sh or from an SSM shell.
#
#   run-e6.sh                       # everything below
#   run-e6.sh steady surge faults   # just these phases
#
# Phases:
#   steady   closed-loop step load, every target x workload
#   open     open-loop fixed rates (latency without coordinated omission)
#   surge    idle -> peak in one second (the vaccine-release moment)
#   faults   R1 kill leader, R2 kill follower, R3 isolate leader + heal, and a
#            planned leader transfer, each followed by raftcheck
#
# Targets: raft always; dynamodb if TABLE_NAME is set; postgres if DATABASE_URL
# is set (Aurora or RDS; set PG_NAME=aurora|rds to label it).
# Costs: RAFT_COST (USD/h of the 3 nodes, `terraform output raft_hourly_cost`),
# PG_COST (USD/h of the database instances).
set -uo pipefail
source /etc/profile.d/e6.sh 2>/dev/null || true
PHASES=${*:-steady open surge faults}
STAMP=$(date -u +%Y%m%d-%H%M%S)
OUT=/results/$STAMP
mkdir -p "$OUT"
RAFT_COST=${RAFT_COST:-0.2175}
PG_COST=${PG_COST:-0}
PG_NAME=${PG_NAME:-postgres}
STAGE=${STAGE:-30s}
WARMUP=${WARMUP:-5s}
WORKERS=${WORKERS:-16,32,64,128,256}
RATES=${RATES:-2000,5000,10000,20000,40000}
SURGE=${SURGE:-500,30000}
WINDOW=${WINDOW:-4}
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$OUT/run.log"; }

targets() {
  echo raft
  [ -n "${TABLE_NAME:-}" ] && echo dynamodb
  [ -n "${DATABASE_URL:-}" ] && echo postgres
}
target_args() { # target -> loadgen flags (where + how to price it)
  case $1 in
    raft) echo "-target raft -cost-hourly $RAFT_COST" ;;
    dynamodb) echo "-target dynamodb -table $TABLE_NAME -cost-mwrites 0.625 -cost-mreads 0.125" ;;
    postgres) echo "-target postgres -cost-hourly $PG_COST" ;;
  esac
}
label() { [ "$1" = postgres ] && echo "$PG_NAME" || echo "$1"; }
run() { # name args...
  local name=$1; shift
  log "run $name: $*"
  lg run "$@" -window-hours "$WINDOW" -json "/results/$STAMP/$name.json" -run-id "${name//[^a-z0-9]/}$RANDOM" \
    -seed-first >"$OUT/$name.txt" 2>&1 || log "  $name exited with $?"
  tail -n 4 "$OUT/$name.txt" | sed 's/^/    /' | tee -a "$OUT/run.log"
}

for phase in $PHASES; do
  case $phase in
  steady)
    for t in $(targets); do for w in spread concentrated hotslot; do
      read -ra TA <<<"$(target_args "$t")"
      run "steady-$(label "$t")-$w" "${TA[@]}" -workload "$w" -workers "$WORKERS" -stage "$STAGE" -warmup "$WARMUP" -no-stop
    done; done ;;
  open)
    for t in $(targets); do for w in concentrated hotslot; do
      read -ra TA <<<"$(target_args "$t")"
      run "open-$(label "$t")-$w" "${TA[@]}" -workload "$w" -rates "$RATES" -stage "$STAGE" -warmup "$WARMUP" -no-stop
    done; done ;;
  surge)
    for t in $(targets); do for w in concentrated hotslot; do
      read -ra TA <<<"$(target_args "$t")"
      run "surge-$(label "$t")-$w" "${TA[@]}" -workload "$w" -surge "$SURGE" -stage "$STAGE" \
        -timeseries "/results/$STAMP/surge-$(label "$t")-$w.ts.csv"
    done; done ;;
  faults)
    for f in "kill-leader@20s" "kill-follower@20s" "isolate-leader@20s -fault heal@40s" "transfer-leader@20s"; do
      name="fault-$(echo "${f%%@*}" | tr -d ' ')"
      # A fixed 3,000 req/s (not 64 closed-loop workers, ~55k req/s on AWS): the
      # history must stay small enough for raftcheck (3.4 M operations needed
      # more than the load generator's 4 GB).
      run "$name" -target raft -cost-hourly "$RAFT_COST" -workload concentrated -rates 3000 -stage 60s -warmup 0s -no-stop \
        -fault $f -history "/results/$STAMP/$name.history.jsonl" -timeseries "/results/$STAMP/$name.ts.csv"
      sleep 5 # let a restarted node catch up before checking
      docker run --rm --network host -v /results:/results --entrypoint raftcheck "$LOADGEN_IMAGE" \
        -nodes "$RAFT_NODES" -history "/results/$STAMP/$name.history.jsonl" -out "/results/$STAMP/$name.check.json" \
        >"$OUT/$name.check.txt" 2>&1
      log "  raftcheck $name: $(grep -E 'PASS|FAIL' "$OUT/$name.check.txt" | head -1)"
    done ;;
  *) log "unknown phase $phase" ;;
  esac
  # after every phase, so results survive a stopped lab session
  [ -n "${RESULTS_BUCKET:-}" ] && aws s3 sync /results/"$STAMP" "s3://$RESULTS_BUCKET/$STAMP/" --only-show-errors
done

if [ -n "${RESULTS_BUCKET:-}" ]; then
  aws s3 sync /results/"$STAMP" "s3://$RESULTS_BUCKET/$STAMP/" --only-show-errors && log "results in s3://$RESULTS_BUCKET/$STAMP/"
fi
log "done: $OUT"
