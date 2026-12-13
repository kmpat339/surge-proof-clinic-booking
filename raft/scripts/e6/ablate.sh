#!/usr/bin/env bash
# Restart every Raft node with experiment overrides (E6 ablations), over SSM.
#
#   raft/scripts/e6/ablate.sh FAST_PATH=false
#   raft/scripts/e6/ablate.sh ELECTION_TIMEOUT=1s HEARTBEAT=100ms
#   raft/scripts/e6/ablate.sh WAL_PREALLOC=false
#   raft/scripts/e6/ablate.sh MAX_PENDING=-1
#   raft/scripts/e6/ablate.sh --reset          # back to the defaults (also re-pulls the image)
#
# Overrides go to /etc/raftnode.env.extra on each node; the WAL is kept, so
# start each measured run with a new loadgen -run-id.
set -euo pipefail
NAME=${NAME:-surge-raft}
REGION=${AWS_REGION:-us-east-1}
IDS=$(aws ec2 describe-instances --region "$REGION" \
  --filters "Name=tag:Project,Values=$NAME" "Name=tag:Role,Values=raft-node" "Name=instance-state-name,Values=running" \
  --query 'Reservations[].Instances[].InstanceId' --output text)
[ -n "$IDS" ] || { echo "no running raft nodes tagged Project=$NAME" >&2; exit 1; }

if [ "${1:-}" = "--reset" ]; then
  CMD='truncate -s0 /etc/raftnode.env.extra && docker pull "$(cat /etc/raftnode.image)" && start-raftnode'
else
  CMD="printf '%s\n' $(printf "'%s' " "$@") > /etc/raftnode.env.extra && start-raftnode"
fi
echo "nodes: $IDS"
echo "running: $CMD"
CID=$(aws ssm send-command --region "$REGION" --instance-ids $IDS --document-name AWS-RunShellScript \
  --parameters "commands=[\"$CMD\"]" --query Command.CommandId --output text)
for id in $IDS; do
  aws ssm wait command-executed --region "$REGION" --command-id "$CID" --instance-id "$id" || true
  aws ssm get-command-invocation --region "$REGION" --command-id "$CID" --instance-id "$id" \
    --query '[InstanceId,Status,StandardOutputContent]' --output text
done
echo "waiting for a leader..."
sleep 5
