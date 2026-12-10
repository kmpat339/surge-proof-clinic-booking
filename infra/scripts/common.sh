#!/usr/bin/env bash
# Shared helpers for the deploy and experiment scripts. Source it, don't run it.
set -euo pipefail

# infra/ and the repository root
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC2034  # used by the scripts that source this file
REPO_ROOT="$(cd "$ROOT/.." && pwd)"
TF_DIR="$ROOT/terraform"

# ---- output

utc() { date -u +%Y-%m-%dT%H:%M:%SZ; }
epoch_ms() { date +%s%3N; }
step() { printf '\n==> %s\n' "$*"; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

# ---- terraform

tf() { terraform -chdir="$TF_DIR" "$@"; }

# Value of a root output, e.g. tfout cluster_name
tfout() { tf output -raw "$1"; }

# Evaluate an expression against the config and state, e.g. tfeval var.aws_region.
# Works before outputs exist (first deploy).
tfeval() { echo "$1" | tf console | tr -d '"'; }

# ---- AWS

require_aws() {
  aws sts get-caller-identity >/dev/null 2>&1 \
    || die "AWS credentials missing or expired. Copy them from Learner Lab (AWS Details) into ~/.aws/credentials."
}

# Resolved once per script, after terraform has been applied
load_stack() {
  REGION="$(tfout region)"
  CLUSTER="$(tfout cluster_name)"
  SERVICE="$(tfout service_name)"
  TARGET_GROUP="$(tfout target_group_arn)"
  export AWS_DEFAULT_REGION="$REGION"
}

running_tasks() {
  aws ecs list-tasks --cluster "$CLUSTER" --service-name "$SERVICE" --desired-status RUNNING \
    --query 'taskArns' --output text | tr '\t' '\n' | sed '/^None$/d;/^$/d'
}

healthy_count() {
  aws elbv2 describe-target-health --target-group-arn "$TARGET_GROUP" \
    --query 'length(TargetHealthDescriptions[?TargetHealth.State==`healthy`])' --output text
}

# Wait until exactly $1 targets are healthy (and nothing is still draining), up to $2 seconds
wait_healthy() {
  local want=$1 timeout=${2:-600} start=$SECONDS healthy draining
  while :; do
    healthy=$(healthy_count)
    draining=$(aws elbv2 describe-target-health --target-group-arn "$TARGET_GROUP" \
      --query 'length(TargetHealthDescriptions[?TargetHealth.State==`draining`])' --output text)
    [ "$healthy" -eq "$want" ] && [ "$draining" -eq 0 ] && return 0
    (( SECONDS - start > timeout )) && die "timed out: $healthy healthy, $draining draining, want $want"
    printf '  %s healthy, %s draining, want %s (%ss)\n' "$healthy" "$draining" "$want" $((SECONDS - start))
    sleep 5
  done
}

# Tasks per AZ, e.g. "us-east-1a=2 us-east-1b=2"
tasks_per_az() {
  local -a tasks
  mapfile -t tasks < <(running_tasks)
  [ "${#tasks[@]}" -eq 0 ] && { echo "none"; return; }
  aws ecs describe-tasks --cluster "$CLUSTER" --tasks "${tasks[@]}" --query 'tasks[].availabilityZone' --output text \
    | tr '\t' '\n' | sort | uniq -c | awk '{printf "%s=%s ", $2, $1}'
  echo
}
