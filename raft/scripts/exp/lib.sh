# shellcheck shell=bash
# Shared helpers for run-exp.sh. On AWS it runs on a load generator (Terraform
# sets RAFT_NODES, TABLE_NAME, RESULTS_BUCKET, LOADGEN_IMAGE, STACK_NAME) and
# changes the Raft nodes over SSM. With EXP_LOCAL=1 it drives a local cluster
# instead: `lg` is a local loadgen binary and LOCAL_CTL restarts the nodes.

# shellcheck disable=SC1091
source /etc/profile.d/e6.sh 2>/dev/null || true
STACK_NAME=${STACK_NAME:-surge-raft}
REGION=${AWS_REGION:-us-east-1}
STAMP=${STAMP:-$(date -u +%Y%m%d-%H%M%S)}
RESULTS=${RESULTS:-/results}
OUT=$RESULTS/$STAMP
mkdir -p "$OUT"
IFS=, read -ra NODES <<<"${RAFT_NODES:?RAFT_NODES is not set}"

log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$OUT/run.log"; }

if [ "${EXP_LOCAL:-0}" = 1 ]; then
  lg() { "${LOADGEN_BIN:?set LOADGEN_BIN to a loadgen binary}" "$@"; }
  raftcheck() { "${RAFTCHECK_BIN:?set RAFTCHECK_BIN}" "$@"; }
else
  # /usr/local/bin/lg (Terraform) runs the loadgen image with /results mounted.
  raftcheck() { docker run --rm --network host -v "$RESULTS:$RESULTS" --entrypoint raftcheck "$LOADGEN_IMAGE" "$@"; }
fi

# run NAME ARGS...: one loadgen run; report in $OUT/NAME.json, output in NAME.txt.
run() {
  local name=$1; shift
  log "run $name: $*"
  lg run "$@" -json "$OUT/$name.json" >"$OUT/$name.txt" 2>&1 || log "  $name exited with $?"
  # The stage table, fault events and fault-recovery rows (the cost table
  # after "cost model:" is left to the .txt/.json), then any warnings.
  { awk '/^cost model:/ { exit } /req\/s|>>>|^fault / || /^[a-z][^ ]* +[0-9.]+s +(n[0-9]+|all|ERR) /' "$OUT/$name.txt" | tail -n 10
    grep WARNING "$OUT/$name.txt"; } | sed 's/^/    /' | tee -a "$OUT/run.log"
}

# A run ID that is new every time (runs never share slots).
rid() { echo "${1//[^a-z0-9]/}$RANDOM$RANDOM" | cut -c1-24; }

# status_all NAME: every node's /status as one JSON array (elections, fast
# path counts, snapshots...), to diff before and after a run.
status_all() {
  local f="$OUT/$1.status.json" first=1 n s
  echo "[" >"$f"
  for n in "${NODES[@]}"; do
    s=$(curl -s -m 2 "http://$n/status") || continue
    [ -n "$s" ] || continue
    [ $first = 1 ] || echo "," >>"$f"
    first=0
    echo "$s" >>"$f"
  done
  echo "]" >>"$f"
}

# metrics_all NAME: every node's Prometheus metrics (fsync, batch and snapshot
# histograms), one file per node.
metrics_all() {
  local i=0 n
  for n in "${NODES[@]}"; do
    i=$((i + 1))
    curl -s -m 2 "http://$n/metrics" >"$OUT/$1.metrics.n$i.txt" || true
  done
}

# wait_leader [timeout s]: until every node answers and one leads with a lease.
wait_leader() {
  local deadline=$((SECONDS + ${1:-90})) up lead n s
  while [ $SECONDS -lt $deadline ]; do
    up=0 lead=0
    for n in "${NODES[@]}"; do
      s=$(curl -s -m 1 "http://$n/status") || continue
      up=$((up + 1))
      echo "$s" | grep -q '"role":"leader"' && echo "$s" | grep -q '"lease_valid":true' && lead=1
    done
    if [ $up = ${#NODES[@]} ] && [ $lead = 1 ]; then sleep 2; return 0; fi
    sleep 1
  done
  log "  WARNING: no healthy cluster after ${1:-90}s"
  return 1
}

# heal_all: clear every injected fault on every node.
heal_all() { local n; for n in "${NODES[@]}"; do curl -s -m 2 -XPOST "http://$n/admin/heal" >/dev/null || true; done; }

# fault_node ADDR JSON: set a node's gray-failure faults (/admin/fault).
fault_node() { curl -s -m 2 -XPOST "http://$1/admin/fault" -H 'Content-Type: application/json' -d "$2" >/dev/null; }

# ---------------------------------------------------------------- node control

if [ "${EXP_LOCAL:-0}" = 1 ]; then
  # LOCAL_CTL env K=V... | fresh   (raft/scripts/exp/local-ctl.sh)
  nodes_env() { "${LOCAL_CTL:?set LOCAL_CTL}" env "$@"; wait_leader; }
  nodes_fresh() { "$LOCAL_CTL" fresh; wait_leader; }
else
  node_ids() {
    aws ec2 describe-instances --region "$REGION" \
      --filters "Name=tag:Project,Values=$STACK_NAME" "Name=tag:Role,Values=raft-node" "Name=instance-state-name,Values=running" \
      --query 'Reservations[].Instances[].InstanceId' --output text
  }
  # ssm_nodes CMD: run a shell command on every Raft node and wait for it.
  ssm_nodes() {
    local ids cid id
    ids=$(node_ids)
    [ -n "$ids" ] || { log "  no running raft nodes tagged Project=$STACK_NAME"; return 1; }
    # shellcheck disable=SC2086
    cid=$(aws ssm send-command --region "$REGION" --instance-ids $ids --document-name AWS-RunShellScript \
      --parameters "$(jq -nc --arg c "$1" '{commands:[$c]}')" --query Command.CommandId --output text) || return 1
    for id in $ids; do
      aws ssm wait command-executed --region "$REGION" --command-id "$cid" --instance-id "$id" 2>/dev/null || true
    done
  }
  # nodes_env K=V...: restart every node with these overrides (none = defaults).
  # The log is kept; use nodes_fresh to start from an empty state machine.
  nodes_env() {
    local lines="" kv
    for kv in "$@"; do lines="$lines$kv\n"; done
    log "  nodes: restart with ${*:-default settings}"
    ssm_nodes "printf '$lines' > /etc/raftnode.env.extra && start-raftnode"
    wait_leader
  }
  # nodes_fresh: wipe every node's log and snapshots and start again (the
  # state machine grows with every seeded run; a big one makes snapshots slow).
  nodes_fresh() {
    log "  nodes: wipe state and restart"
    ssm_nodes "stop-raftnode --wipe"
    ssm_nodes "start-raftnode"
    wait_leader
  }
fi

sync_results() {
  if [ -n "${RESULTS_BUCKET:-}" ] && [ "${EXP_LOCAL:-0}" != 1 ]; then
    aws s3 sync "$OUT" "s3://$RESULTS_BUCKET/$STAMP/" --only-show-errors && log "results in s3://$RESULTS_BUCKET/$STAMP/"
  fi
}

# preflight: the nodes answer, have the admin endpoints, and (on AWS) can be
# restarted over SSM. Problems are logged; the phases still run.
preflight() {
  local code
  wait_leader 30 || log "WARNING: the Raft cluster is not healthy"
  code=$(curl -s -o /dev/null -w '%{http_code}' -m 2 -XPOST "http://${NODES[0]}/admin/heal")
  [ "$code" = 200 ] || log "WARNING: admin endpoints off (HTTP $code): set admin_endpoints = true in Terraform; faults will fail"
  if [ "${EXP_LOCAL:-0}" != 1 ] && [ -z "$(node_ids 2>/dev/null)" ]; then
    log "WARNING: cannot list the Raft nodes (ec2:DescribeInstances) from here: node restarts and wipes will fail"
  fi
}

finish() {
  sync_results
  log "done: $OUT"
}
