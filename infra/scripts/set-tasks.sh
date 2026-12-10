#!/usr/bin/env bash
# E1: set a fixed number of booking tasks and wait until exactly that many are healthy
# behind the ALB, so a load test never starts on a half-ready cluster.
#
#   infra/scripts/set-tasks.sh 4
#
# No terraform run: the ECS service ignores desired_count changes after the first apply.
set -euo pipefail
source "$(dirname "$0")/common.sh"

n="${1:-}"
[[ "$n" =~ ^[0-9]+$ ]] && [ "$n" -ge 1 ] || die "usage: $0 <task count>, e.g. $0 4"

require_aws
load_stack

if [ "$(tfout autoscaling_enabled)" = true ]; then
  warn "autoscaling is on and will change the count again. For E1 apply with -var autoscaling_enabled=false."
fi

echo "$(utc) setting $SERVICE to $n tasks"
aws ecs update-service --cluster "$CLUSTER" --service "$SERVICE" --desired-count "$n" >/dev/null

aws ecs wait services-stable --cluster "$CLUSTER" --services "$SERVICE"
wait_healthy "$n"

echo "$(utc) $n tasks healthy; per AZ: $(tasks_per_az)"
