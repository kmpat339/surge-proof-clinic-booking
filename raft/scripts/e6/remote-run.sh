#!/usr/bin/env bash
# Run run-e6.sh on the first load generator over SSM, from your machine.
#
#   raft/scripts/e6/remote-run.sh steady surge
#   PG_URL="$(terraform -chdir=raft/deploy/terraform output -raw aurora_url)" PG_NAME=aurora PG_COST=0.146 raft/scripts/e6/remote-run.sh steady
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
TF="$ROOT/raft/deploy/terraform"
REGION=${AWS_REGION:-us-east-1}
BUCKET=$(terraform -chdir="$TF" output -raw results_bucket)
LG=$(terraform -chdir="$TF" output -json loadgen | python3 -c "import json,sys; print(json.load(sys.stdin)['instance_ids'][0])")
RAFT_COST=$(terraform -chdir="$TF" output -raw raft_hourly_cost)
aws s3 cp "$ROOT/raft/scripts/e6/run-e6.sh" "s3://$BUCKET/scripts/run-e6.sh" --only-show-errors
ENVS="RAFT_COST=$RAFT_COST PG_NAME=${PG_NAME:-postgres} PG_COST=${PG_COST:-0}"
[ -n "${PG_URL:-}" ] && ENVS="$ENVS DATABASE_URL='$PG_URL'"
for k in STAGE WARMUP WORKERS RATES SURGE WINDOW; do [ -n "${!k:-}" ] && ENVS="$ENVS $k=${!k}"; done
CMD="aws s3 cp s3://$BUCKET/scripts/run-e6.sh /usr/local/bin/run-e6.sh && sed -i 's/\r$//' /usr/local/bin/run-e6.sh && chmod +x /usr/local/bin/run-e6.sh && source /etc/profile.d/e6.sh && $ENVS run-e6.sh $*"
CID=$(aws ssm send-command --region "$REGION" --instance-ids "$LG" --document-name AWS-RunShellScript \
  --timeout-seconds 28800 --parameters "{\"commands\":[\"$CMD\"],\"executionTimeout\":[\"28800\"]}" \
  --query Command.CommandId --output text)
echo "started on $LG (command $CID). Follow it with:"
echo "  aws ssm get-command-invocation --region $REGION --command-id $CID --instance-id $LG --query StandardOutputContent --output text"
echo "results land in s3://$BUCKET/<stamp>/ ; fetch them with: aws s3 sync s3://$BUCKET/ raft/results/"
