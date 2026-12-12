#!/usr/bin/env bash
# The extra Raft experiments (E7-E14), with no manual steps between runs.
# Runs ON a load generator (start it from your machine with remote-exp.sh or
# remote-exp.ps1), or against a local cluster with EXP_LOCAL=1 (local-ctl.sh).
#
#   run-exp.sh                    # the default set (about 3.5 h on AWS)
#   run-exp.sh ratio coldsurge    # just these phases
#   QUICK=1 run-exp.sh ratio      # fewer points and shorter runs (a dry run)
#   RATIO_BACKENDS=dynamodb RATIOS=0.5 run-exp.sh ratio   # redo one point
#
# Phases (each writes JSON/CSV under /results/<stamp>/ and syncs it to S3):
#   ratio      E7  demand:supply sweep (rejection-heavy vs not), Raft vs DynamoDB
#                  (plain and read-before-write) vs Postgres, cost per attempt
#   coldsurge  E8  idle -> peak in one second: Raft (with and without admission
#                  control) vs a brand-new DynamoDB table vs a pre-warmed one
#   gray       E9  gray failures and partial partitions, each checked by raftcheck
#   failover   E10 election-timeout sweep: 50+ leader crashes per setting (CDF),
#                  and false elections under network jitter
#   catchup    E11 a follower cut off for 10 s / 60 s / 5 min, then healed
#   batch      E12 max batch size vs the latency-throughput curve (label the
#                  disk with DISK=nvme|gp3 and run it on both deployments);
#                  BATCH_SLOTS (default 1,000,000) slots so it stays write-heavy
#   snapshot   E13 snapshot pauses vs state-machine size
#   multiraft  E14 1 vs 3 Raft groups with one leader per machine
#                  (MR_SLOTS per clinic x 1000 clinics, default 1,000,000 slots)
#   soak           long run (SOAK_MIN, default 120) with a follower killed every 15 min
#                  (SOAK_SLOTS per clinic, default 25 per minute of soak, at most 1000)
#
# The slot counts are sized so the dataset is not sold out mid-run: once it
# is, almost every request is a cheap rejection and a write-path comparison
# (batch size, number of groups) shows nothing. They are also capped by memory:
# the state machine is in RAM, about 1.2 KB per slot with the log, snapshot
# buffer and GC headroom, so a c7g.large (4 GB) holds about 1M slots; 3M got
# raftnode OOM-killed. Raise them only on bigger nodes.
#
# Targets: raft always; DynamoDB when TABLE_NAME is set; Postgres when
# DATABASE_URL is set (PG_NAME=aurora|rds labels it, PG_COST its USD/hour).
# Every Raft run starts from a wiped cluster where it matters (nodes_fresh).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=lib.sh
source "$HERE/lib.sh"

PHASES=${*:-ratio coldsurge gray failover catchup batch snapshot multiraft}
QUICK=${QUICK:-0}
RAFT_COST=${RAFT_COST:-0.2175}
PG_COST=${PG_COST:-0}
PG_NAME=${PG_NAME:-postgres}
MIX=hold=80,confirm=20 # no releases: every slot is either free or gone
log "experiments $PHASES -> $OUT (quick=$QUICK)"

backends() {
  # shellcheck disable=SC2086 # a space-separated list
  if [ -n "${RATIO_BACKENDS:-}" ]; then printf '%s\n' $RATIO_BACKENDS; return; fi # e.g. "dynamodb" to redo one
  echo raft
  if [ -n "${TABLE_NAME:-}" ]; then echo dynamodb; echo dynamodb-precheck; fi
  if [ -n "${DATABASE_URL:-}" ]; then echo postgres; fi
}
target_args() { # backend [table] -> loadgen flags
  case $1 in
    raft | raft-*) echo "-target raft -cost-hourly $RAFT_COST" ;;
    dynamodb*) echo "-target dynamodb -table ${2:-$TABLE_NAME} -cost-mwrites 0.625 -cost-mreads 0.125 $([ "$1" = dynamodb-precheck ] && echo -dynamo-precheck)" ;;
    postgres) echo "-target postgres -cost-hourly $PG_COST" ;;
  esac
}
label() { [ "$1" = postgres ] && echo "$PG_NAME" || echo "$1"; }
calc() { python3 -c "import math; print($1)"; }

# ------------------------------------------------------------------ E7 ratio
phase_ratio() {
  local rep w r b
  local rate=${RATIO_RATE:-4000} stage=${RATIO_STAGE:-60} warm=${RATIO_WARMUP:-15}
  local ratios=${RATIOS:-0.5 1 2 5 10 50} workloads=${RATIO_WORKLOADS:-concentrated spread} reps=${REPS:-1}
  if [ "$QUICK" = 1 ]; then rate=2000 stage=20 warm=5 ratios="1 10" workloads=concentrated; fi
  for rep in $(seq 1 "$reps"); do for w in $workloads; do for r in $ratios; do
    # hold attempts in the run / ratio = slots, so ratio = demand:supply
    local total clinics slots
    total=$(calc "max(1, int($rate * ($stage + $warm) * 0.8 / $r))")
    if [ "$w" = concentrated ]; then clinics=1 slots=$total; else clinics=100 slots=$(calc "max(1, math.ceil($total / 100))"); fi
    for b in $(backends | shuf); do # random order per point: drift does not line up with one backend
      local name
      name="ratio-$(label "$b")-$w-r$r-$rep"
      read -ra TA <<<"$(target_args "$b")"
      [ "$b" = raft ] && nodes_fresh && status_all "$name.pre"
      run "$name" "${TA[@]}" -workload "$w" -clinics "$clinics" -slots "$slots" -mix "$MIX" -rates "$rate" \
        -stage "${stage}s" -warmup "${warm}s" -no-stop -seed-first -run-id "$(rid "$name")"
      [ "$b" = raft ] && status_all "$name.post"
    done
  done; done; done
}

# ------------------------------------------------------------------ E8 cold surge
new_table() { # NAME [warm write units] -> creates an on-demand table like the team's, waits until usable
  # shellcheck disable=SC2054 # the commas belong to the AWS CLI's shorthand syntax
  local args=(--table-name "$1" --billing-mode PAY_PER_REQUEST
    --attribute-definitions AttributeName=clinic_id,AttributeType=S AttributeName=slot_id,AttributeType=S
    --key-schema AttributeName=clinic_id,KeyType=HASH AttributeName=slot_id,KeyType=RANGE --region "$REGION")
  [ -n "${2:-}" ] && args+=(--warm-throughput "WriteUnitsPerSecond=$2,ReadUnitsPerSecond=$((3 * $2))")
  aws dynamodb create-table "${args[@]}" >/dev/null || return 1
  aws dynamodb wait table-exists --table-name "$1" --region "$REGION"
  if [ -n "${2:-}" ]; then # warm throughput is applied in the background
    for _ in $(seq 1 120); do
      local st
      st=$(aws dynamodb describe-table --table-name "$1" --region "$REGION" --query 'Table.WarmThroughput.Status' --output text 2>/dev/null)
      [ "$st" = ACTIVE ] && break
      sleep 10
    done
  fi
}
phase_coldsurge() {
  local rep b
  local surge=${SURGE:-200,20000} stage=${SURGE_STAGE:-60} reps=${REPS:-1}
  [ "$QUICK" = 1 ] && surge=200,5000 stage=15
  local peak=${surge#*,} slots
  slots=$(calc "max(1000, int($peak * $stage * 0.8 / 10))") # demand:supply 10 at peak
  local list="raft raft-noadmission"
  [ -n "${TABLE_NAME:-}" ] && list="$list dynamodb-cold dynamodb-warm"
  [ -n "${DATABASE_URL:-}" ] && list="$list postgres"
  for rep in $(seq 1 "$reps"); do for b in $list; do
    local name table="" TA
    name="surge-$(label "$b")-$rep"
    case $b in
      raft) nodes_env && nodes_fresh ;;
      raft-noadmission) nodes_env MAX_PENDING=-1 && nodes_fresh ;;
      dynamodb-cold) table="$STACK_NAME-cold-$STAMP-$rep"; new_table "$table" || { log "  cannot create $table"; continue; } ;;
      dynamodb-warm) table="$STACK_NAME-warm-$STAMP-$rep"; new_table "$table" "${WARM_WRITES:-20000}" || { log "  cannot create a warm table (warm throughput not allowed here?)"; continue; } ;;
    esac
    read -ra TA <<<"$(target_args "$b" "$table")"
    run "$name" "${TA[@]}" -workload concentrated -clinics 1 -slots "$slots" -mix "$MIX" -surge "$surge" \
      -stage "${stage}s" -seed-first -run-id "$(rid "$name")" -timeseries "$OUT/$name.ts.csv"
    [ -n "$table" ] && aws dynamodb delete-table --table-name "$table" --region "$REGION" >/dev/null
  done; done
  nodes_env
}

# ------------------------------------------------------------------ E9 gray failures
phase_gray() {
  local f
  local rate=${GRAY_RATE:-3000} before=${GRAY_BEFORE:-30} during=${GRAY_FAULT:-60} after=${GRAY_AFTER:-30}
  local faults=${GRAY_FAULTS:-none slow-disk-follower:50ms slow-disk-leader:50ms slow-link-follower:100ms/20ms lossy-link-follower:0.2 lossy-leader:0.05 oneway-follower partial-leader cpu-leader:2 clock-leader:5s isolate-leader}
  [ "$QUICK" = 1 ] && before=5 during=10 after=5 faults="none slow-disk-leader:50ms partial-leader"
  for f in $faults; do
    local name="gray-${f//[:\/]/_}" fl=()
    [ "$f" != none ] && fl=(-fault "$f@${before}s" -fault "heal@$((before + during))s")
    nodes_fresh
    status_all "$name.pre"
    run "$name" -target raft -cost-hourly "$RAFT_COST" -workload concentrated -mix "$MIX" -rates "$rate" \
      -stage "$((before + during + after))s" -warmup 0s -no-stop -seed-first -run-id "$(rid "$name")" "${fl[@]}" \
      -history "$OUT/$name.history.jsonl" -timeseries "$OUT/$name.ts.csv"
    heal_all
    sleep 3
    status_all "$name.post"
    raftcheck -nodes "$RAFT_NODES" -history "$OUT/$name.history.jsonl" -out "$OUT/$name.check.json" >"$OUT/$name.check.txt" 2>&1
    log "  raftcheck $name: $(grep -E 'PASS|FAIL' "$OUT/$name.check.txt" | head -1)"
    gzip -f "$OUT/$name.history.jsonl"
  done
}

# ------------------------------------------------------------------ E10 failover
phase_failover() {
  local et
  local timeouts=${FO_TIMEOUTS:-150ms 300ms 500ms 1s} trials=${FO_TRIALS:-50} jitter_s=${FO_JITTER_S:-120}
  [ "$QUICK" = 1 ] && timeouts="500ms" trials=3 jitter_s=10
  for et in $timeouts; do
    local ms hb
    ms=$(calc "int(float('${et%ms}') if '$et'.endswith('ms') else float('${et%s}') * 1000)")
    hb="$((ms / 10))ms"
    nodes_env ELECTION_TIMEOUT="$et" HEARTBEAT="$hb"
    log "failover $et (heartbeat $hb): $trials leader crashes"
    lg failover -nodes "$RAFT_NODES" -trials "$trials" -label "$et" -csv "$OUT/failover-$et.csv" \
      ${FO_RESTART:+-restart "$FO_RESTART"} >"$OUT/failover-$et.txt" 2>&1
    tail -n 2 "$OUT/failover-$et.txt" | sed 's/^/    /' | tee -a "$OUT/run.log"
    # False elections: 20 ms +/- 10 ms on every Raft link, light load.
    wait_leader
    status_all "jitter-$et.pre"
    local n m
    for n in "${NODES[@]}"; do
      local links="" id
      for m in "${NODES[@]}"; do
        [ "$m" = "$n" ] && continue
        id=$(curl -s -m 2 "http://$m/status" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
        links="$links\"$id\":{\"delay\":\"${FO_JITTER_DELAY:-20ms}\",\"jitter\":\"${FO_JITTER:-10ms}\"},"
      done
      fault_node "$n" "{\"links\":{${links%,}}}"
    done
    run "jitter-$et" -target raft -workload concentrated -mix "$MIX" -rates 500 -stage "${jitter_s}s" -warmup 0s \
      -no-stop -seed-first -run-id "$(rid "jitter$et")" -timeseries "$OUT/jitter-$et.ts.csv"
    heal_all
    status_all "jitter-$et.post"
  done
  nodes_env
}

# ------------------------------------------------------------------ E11 catch-up
phase_catchup() {
  local o
  local outages=${CU_OUTAGES:-10 60 300} rate=${CU_RATE:-3000}
  [ "$QUICK" = 1 ] && outages="5"
  for o in $outages; do
    local name="catchup-${o}s" id
    id=$(rid "$name")
    nodes_fresh
    lg seed -target raft -workload concentrated -run-id "$id" >"$OUT/$name.seed.txt" 2>&1
    log "catch-up: follower cut off for ${o}s at $rate req/s"
    lg run -target raft -workload concentrated -mix "$MIX" -run-id "$id" -rates "$rate" -stage "$((o + 70))s" \
      -warmup 0s -no-stop -fault isolate-follower@10s -json "$OUT/$name.json" -timeseries "$OUT/$name.ts.csv" \
      >"$OUT/$name.txt" 2>&1 &
    local pid=$!
    sleep $((10 + o + ${CU_STARTUP:-2}))
    lg catchup -nodes "$RAFT_NODES" -heal -label "${o}s" -json "$OUT/$name.catchup.json" | tee -a "$OUT/run.log"
    wait $pid
    metrics_all "$name"
  done
}

# ------------------------------------------------------------------ E12 batching
phase_batch() {
  local b
  local batches=${BATCHES:-1 16 64 2048} rates=${BATCH_RATES:-1000,5000,10000,20000} disk=${DISK:-disk}
  local slots=${BATCH_SLOTS:-1000000} stage=${BATCH_STAGE:-20}
  [ "$QUICK" = 1 ] && batches="1 2048" rates=1000,4000 slots=100000
  for b in $batches; do
    local name="batch-$disk-b$b" id
    id=$(rid "$name")
    # Seed with the default batch size (with MAX_BATCH=1 a 1M-slot seed takes
    # minutes), then restart with the batch size under test; the log is kept.
    nodes_env && nodes_fresh
    lg seed -target raft -workload concentrated -slots "$slots" -run-id "$id" >"$OUT/$name.seed.txt" 2>&1 ||
      log "  $name seed exited with $?"
    nodes_env MAX_BATCH="$b"
    metrics_all "$name.pre"
    run "$name" -target raft -cost-hourly "$RAFT_COST" -workload concentrated -slots "$slots" -mix "$MIX" -rates "$rates" \
      -stage "${stage}s" -warmup "$(( stage / 4 ))s" -no-stop -run-id "$id"
    metrics_all "$name.post"
  done
  nodes_env
}

# ------------------------------------------------------------------ E13 snapshots
phase_snapshot() {
  local n
  local states=${SNAP_STATES:-100000 1000000} rate=${SNAP_RATE:-3000}
  [ "$QUICK" = 1 ] && states="100000"
  for n in $states; do
    local name="snapshot-$n"
    nodes_fresh
    log "snapshot: seeding $n slots of background state"
    lg seed -target raft -workload spread -clinics 1000 -slots "$((n / 1000))" -run-id "$(rid bulk)" >"$OUT/$name.seed.txt" 2>&1
    metrics_all "$name.pre"
    run "$name" -target raft -workload concentrated -mix "$MIX" -rates "$rate" -stage "${SNAP_STAGE:-120}s" -warmup 0s \
      -no-stop -seed-first -run-id "$(rid "$name")" -timeseries "$OUT/$name.ts.csv"
    metrics_all "$name.post"
  done
}

# ------------------------------------------------------------------ E14 Multi-Raft
phase_multiraft() {
  local g
  # Write-heavy by default (MR_MIX=$MIX): a second group only adds leaders,
  # so the comparison has to load the write path. MR_MIX=browse uses the
  # proposal's browse-heavy mix instead (70% list reads of whole clinics,
  # which saturate on serialisation long before the leaders do).
  local rates=${MR_RATES:-5000,10000,15000,20000,30000} slots=${MR_SLOTS:-1000} stage=${MR_STAGE:-15}
  local mix=${MR_MIX:-$MIX} mixarg=()
  [ "$QUICK" = 1 ] && rates=2000,5000 slots=200
  [ "$mix" = browse ] || mixarg=(-mix "$mix")
  for g in 1 3; do
    local name="multiraft-g$g"
    [ "$mix" = browse ] && name="multiraft-browse-g$g"
    nodes_env GROUPS="$g" && nodes_fresh
    status_all "$name.pre"
    run "$name" -target raft -cost-hourly "$RAFT_COST" -workload spread -clinics 1000 -slots "$slots" "${mixarg[@]}" \
      -rates "$rates" -stage "${stage}s" -warmup "$(( stage / 4 ))s" -no-stop -seed-first -run-id "$(rid "$name")"
    status_all "$name.post"
  done
  nodes_env && nodes_fresh
}

# ------------------------------------------------------------------ soak
phase_soak() {
  local t
  local min=${SOAK_MIN:-120} rate=${SOAK_RATE:-3000} fl=()
  [ "$QUICK" = 1 ] && min=2
  local slots=${SOAK_SLOTS:-$(( min * 25 > 1000 ? 1000 : (min * 25 > 200 ? min * 25 : 200) ))}
  for t in $(seq 15 15 $((min - 1))); do fl+=(-fault "kill-follower@${t}m"); done
  nodes_fresh
  ( while sleep 60; do status_all "soak-$(date -u +%H%M)"; done ) &
  local sampler=$!
  run soak -target raft -cost-hourly "$RAFT_COST" -workload spread -clinics 1000 -slots "$slots" -rates "$rate" \
    -stage "${min}m" -warmup 0s -no-stop -seed-first -run-id "$(rid soak)" "${fl[@]}" -timeseries "$OUT/soak.ts.csv"
  kill $sampler 2>/dev/null
}

preflight
for phase in $PHASES; do
  if declare -F "phase_$phase" >/dev/null; then
    log "=== $phase"
    "phase_$phase"
    sync_results # a stopped lab session loses nothing that finished
  else
    log "unknown phase $phase"
  fi
done
heal_all
finish
