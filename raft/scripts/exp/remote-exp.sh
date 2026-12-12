#!/usr/bin/env bash
# Start run-exp.sh on the first load generator, from your machine (needs the
# AWS CLI and Terraform; on Windows use remote-exp.ps1). The run continues on
# the load generator after this returns; results go to S3 as they finish.
#
#   raft/scripts/exp/remote-exp.sh ratio coldsurge gray        # start these phases
#   QUICK=1 raft/scripts/exp/remote-exp.sh gray                # short dry run first
#   PG_URL="$(terraform -chdir=raft/deploy/terraform output -raw aurora_url)" PG_NAME=aurora PG_COST=0.146 \
#     raft/scripts/exp/remote-exp.sh ratio
#   raft/scripts/exp/remote-exp.sh --log                       # the running experiment's log
#   raft/scripts/exp/remote-exp.sh --fetch                     # copy every result to ./raft/results/
#
# Any tuning variable from run-exp.sh's header (RATIOS="1 10 50", FO_TRIALS=100,
# GRAY_FAULTS=..., REPS=3...) is passed through when set.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
TF="$ROOT/raft/deploy/terraform"
REGION=${AWS_REGION:-us-east-1}
BUCKET=$(terraform -chdir="$TF" output -raw results_bucket)
LG=$(terraform -chdir="$TF" output -json loadgen | python3 -c "import json,sys; print(json.load(sys.stdin)['instance_ids'][0])")

ssm() { # command -> output (waits)
  local cid
  cid=$(aws ssm send-command --region "$REGION" --instance-ids "$LG" --document-name AWS-RunShellScript \
    --parameters "$(python3 -c 'import json,sys; print(json.dumps({"commands":[sys.argv[1]]}))' "$1")" \
    --query Command.CommandId --output text)
  aws ssm wait command-executed --region "$REGION" --command-id "$cid" --instance-id "$LG" 2>/dev/null || true
  aws ssm get-command-invocation --region "$REGION" --command-id "$cid" --instance-id "$LG" --query StandardOutputContent --output text
}

# shellcheck disable=SC2016 # the --log command expands on the load generator
case ${1:-} in
  --log) ssm 'tail -n 60 "$(ls -t /results/exp-*.log | head -1)"'; exit ;;
  --fetch) mkdir -p "$ROOT/raft/results"; aws s3 sync "s3://$BUCKET/" "$ROOT/raft/results/" --exclude 'scripts/*'; echo "results in $ROOT/raft/results/"; exit ;;
esac

STAMP=$(date -u +%Y%m%d-%H%M%S)
for f in lib.sh run-exp.sh; do aws s3 cp "$ROOT/raft/scripts/exp/$f" "s3://$BUCKET/scripts/exp/$f" --only-show-errors; done
ENVS="STAMP=$STAMP RAFT_COST=$(terraform -chdir="$TF" output -raw raft_hourly_cost)"
[ -n "${PG_URL:-}" ] && ENVS="$ENVS DATABASE_URL='$PG_URL'"
for k in PG_NAME PG_COST QUICK REPS RATIO_RATE RATIO_STAGE RATIO_WARMUP RATIOS RATIO_WORKLOADS RATIO_BACKENDS SURGE SURGE_STAGE WARM_WRITES \
  GRAY_RATE GRAY_BEFORE GRAY_FAULT GRAY_AFTER GRAY_FAULTS FO_TIMEOUTS FO_TRIALS FO_JITTER_S FO_JITTER FO_JITTER_DELAY \
  CU_OUTAGES CU_RATE BATCHES BATCH_RATES BATCH_STAGE DISK SNAP_STATES SNAP_RATE SNAP_STAGE MR_RATES MR_STAGE MR_SLOTS MR_MIX SOAK_MIN SOAK_RATE SOAK_SLOTS BATCH_SLOTS; do
  [ -n "${!k:-}" ] && ENVS="$ENVS $k='${!k}'"
done
# systemd-run, not nohup: SSM stops a command's whole process tree after its
# 1-hour execution timeout, which killed earlier runs mid-way.
CMD="mkdir -p /opt/exp && aws s3 cp s3://$BUCKET/scripts/exp/ /opt/exp/ --recursive --only-show-errors && sed -i 's/\r$//' /opt/exp/*.sh && chmod +x /opt/exp/*.sh && \
systemd-run --unit=exp-$STAMP --collect --quiet --setenv=HOME=/root /bin/bash -c \"env $ENVS /opt/exp/run-exp.sh $* > /results/exp-$STAMP.log 2>&1\" && echo started"
ssm "$CMD"
echo "experiments $* started on $LG; results: s3://$BUCKET/$STAMP/"
echo "  follow:  raft/scripts/exp/remote-exp.sh --log"
echo "  fetch:   raft/scripts/exp/remote-exp.sh --fetch   then   python raft/scripts/exp/analyze.py raft/results/$STAMP"
