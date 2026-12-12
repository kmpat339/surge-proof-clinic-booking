#!/usr/bin/env bash
# A 3-node Raft cluster on this machine for run-exp.sh with EXP_LOCAL=1
# (Linux, macOS or WSL). Nodes listen on 127.0.0.1: API 7001-7003, Raft
# 7101-7103, binary protocol 7201-7203, with the admin (fault) endpoints on.
#
#   local-ctl.sh start | stop | fresh        # fresh = stop, wipe the data, start
#   local-ctl.sh env K=V ...                 # restart with these overrides (none = defaults)
#   local-ctl.sh start-one n2                # restart one node (after a crash)
#
# A whole local experiment run, from the repo root:
#
#   go build -o bin/raftnode ./raft/cmd/raftnode
#   go build -o bin/loadgen ./raft/cmd/loadgen && go build -o bin/raftcheck ./raft/cmd/raftcheck
#   export RAFTNODE_BIN=$PWD/bin/raftnode LOCAL_DIR=/tmp/raft-exp
#   raft/scripts/exp/local-ctl.sh start
#   EXP_LOCAL=1 LOADGEN_BIN=$PWD/bin/loadgen RAFTCHECK_BIN=$PWD/bin/raftcheck RESULTS=$PWD/results \
#     LOCAL_CTL=$PWD/raft/scripts/exp/local-ctl.sh RAFT_NODES=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
#     FO_RESTART="$PWD/raft/scripts/exp/local-ctl.sh start-one {id}" QUICK=1 raft/scripts/exp/run-exp.sh gray failover
set -euo pipefail
DIR=${LOCAL_DIR:-/tmp/raft-exp}
BIN=${RAFTNODE_BIN:-raftnode}
mkdir -p "$DIR"
touch "$DIR/env.extra"
RP="n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103"
AP="n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"

start_one() {
  local id=$1 i=${1#n}
  stop_one "$id"
  # shellcheck disable=SC2046
  env ADMIN_ENDPOINTS=true $(grep -v '^$' "$DIR/env.extra" || true) nohup "$BIN" -id "$id" -data "$DIR/d$i" \
    -raft-listen "127.0.0.1:710$i" -api-listen "127.0.0.1:700$i" -raft-peers "$RP" -api-peers "$AP" \
    >>"$DIR/$id.log" 2>&1 &
  echo $! >"$DIR/$id.pid"
}
stop_one() {
  local f="$DIR/$1.pid"
  if [ -f "$f" ]; then
    kill -9 "$(cat "$f")" 2>/dev/null || true
    for _ in $(seq 1 50); do kill -0 "$(cat "$f")" 2>/dev/null || break; sleep 0.1; done
    rm -f "$f"
  fi
  # and anything else still serving this node's ports (a node started by hand)
  pkill -9 -f -- "-id $1 -data $DIR/d" 2>/dev/null || true
  for _ in $(seq 1 50); do pgrep -f -- "-id $1 -data $DIR/d" >/dev/null || break; sleep 0.1; done
}
start() { for id in n1 n2 n3; do start_one $id; done; }
stop() { for id in n1 n2 n3; do stop_one $id; done; }

case ${1:-} in
  start) start ;;
  stop) stop ;;
  start-one) start_one "$2" ;;
  fresh) stop; rm -rf "$DIR"/d1 "$DIR"/d2 "$DIR"/d3; start ;;
  env) shift; printf '%s\n' "$@" >"$DIR/env.extra"; stop; start ;;
  *) echo "usage: $0 start|stop|fresh|start-one ID|env K=V..." >&2; exit 2 ;;
esac
