#!/usr/bin/env bash
# E5 fault injection. Injects one fault, then watches recovery and logs every step with
# UTC and epoch-ms times, so the log lines up with Locust's history and CloudWatch.
#
#   infra/scripts/fault-inject.sh kill-tasks 1 --label F1                  # 1 of 4 servers
#   infra/scripts/fault-inject.sh kill-tasks 2 --label F2                  # 2 of 4 at once
#   infra/scripts/fault-inject.sh kill-tasks 2 --label F3 --delay 90       # mid-spike, while autoscaling reacts
#   infra/scripts/fault-inject.sh kill-tasks 1 --mode freeze --label F1h   # hung server: ALB health check must notice
#   infra/scripts/fault-inject.sh reboot-redis --label F4
#
# Modes for kill-tasks:
#   stop    aws ecs stop-task. ECS deregisters the task from the ALB at once, then sends
#           SIGTERM (SIGKILL after booking_stop_timeout). Health-check settings don't matter.
#   freeze  SIGSTOP the server inside the task through ECS Exec. The task looks alive to ECS
#           but answers nothing, so only the ALB health check can detect it; this is the
#           mode that compares 30s x 2 with 10s x 2. Needs the session-manager-plugin.
#
# Events are appended to $FAULT_LOG (default results/local/faults.csv).
set -euo pipefail
source "$(dirname "$0")/common.sh"

usage() { sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

action="${1:-}"; shift || true
[[ "$action" =~ ^(kill-tasks|reboot-redis)$ ]] || usage
count=1
if [ "$action" = kill-tasks ]; then
  count="${1:-}"; shift || true
  [[ "$count" =~ ^[0-9]+$ ]] && [ "$count" -ge 1 ] || usage
fi

mode=stop delay=0 label="" timeout=900
while [ $# -gt 0 ]; do
  case "$1" in
    --mode) mode="$2"; shift 2 ;;
    --delay) delay="$2"; shift 2 ;;
    --label) label="$2"; shift 2 ;;
    --timeout) timeout="$2"; shift 2 ;;
    *) usage ;;
  esac
done
[[ "$mode" =~ ^(stop|freeze)$ ]] || die "--mode must be stop or freeze"
label="${label:-$action}"

FAULT_LOG="${FAULT_LOG:-$REPO_ROOT/results/local/faults.csv}"
mkdir -p "$(dirname "$FAULT_LOG")"
[ -s "$FAULT_LOG" ] || echo "utc,epoch_ms,label,event,elapsed_s,detail" > "$FAULT_LOG"

T0=""
log() { # event, detail
  local now elapsed=""
  now=$(epoch_ms)
  [ -n "$T0" ] && elapsed=$(awk -v a="$now" -v b="$T0" 'BEGIN{printf "%.1f", (a-b)/1000}')
  echo "$(utc),$now,$label,$1,$elapsed,$2" >> "$FAULT_LOG"
  printf '%s  %-22s %6ss  %s\n' "$(utc)" "$1" "${elapsed:-0.0}" "$2"
}

require_aws
load_stack

if [ "$delay" -gt 0 ]; then
  echo "$(utc) injecting $label in ${delay}s"
  sleep "$delay"
fi

# ---------------------------------------------------------------- kill-tasks

kill_tasks() {
  if [ "$mode" = freeze ] && ! command -v session-manager-plugin >/dev/null; then
    die "--mode freeze needs the AWS session-manager-plugin: https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html"
  fi

  local before_tasks before_healthy
  before_tasks=$(running_tasks)
  before_healthy=$(healthy_count)
  local running; running=$(echo "$before_tasks" | grep -c . || true)
  [ "$count" -le "$running" ] || die "asked to kill $count but only $running tasks are running"

  # victim lines: "<task arn> <az> <private ip>"
  local victims
  victims=$(echo "$before_tasks" | shuf -n "$count" | xargs aws ecs describe-tasks --cluster "$CLUSTER" --tasks \
    --query 'tasks[].[taskArn, availabilityZone, attachments[0].details[?name==`privateIPv4Address`].value | [0]]' \
    --output text)

  T0=$(epoch_ms)
  log fault_start "mode=$mode kill=$count running=$running healthy=$before_healthy"

  local arn az ip
  while read -r arn az ip; do
    if [ "$mode" = stop ]; then
      aws ecs stop-task --cluster "$CLUSTER" --task "$arn" --reason "E5 fault injection $label" >/dev/null &
    else
      # pidof finds the server binary by name (booking, or smoke before it exists), so
      # neither the init process nor the exec agent is frozen. (BusyBox's pkill -x matches
      # the full path /booking, so "pkill -x booking" would silently freeze nothing.)
      aws ecs execute-command --cluster "$CLUSTER" --task "$arn" --container booking --interactive \
        --command "sh -c 'kill -STOP \$(pidof booking smoke)'" >/dev/null 2>&1 &
    fi
  done <<< "$victims"
  wait
  while read -r arn az ip; do log injected "task=${arn##*/} az=$az ip=$ip"; done <<< "$victims"

  # ---- watch recovery
  declare -A gone=()
  local launched="" states healthy now_tasks new
  while :; do
    states=$(aws elbv2 describe-target-health --target-group-arn "$TARGET_GROUP" --output json \
      | jq -r '.TargetHealthDescriptions[] | "\(.Target.Id) \(.TargetHealth.State)"')

    # ALB stops routing to a victim once it is no longer "healthy"
    while read -r arn az ip; do
      [ -n "${gone[$ip]:-}" ] && continue
      local st; st=$(awk -v ip="$ip" '$1==ip {print $2}' <<< "$states")
      if [ "$st" != healthy ]; then
        gone[$ip]=1
        log alb_stopped_routing "ip=$ip state=${st:-deregistered}"
      fi
    done <<< "$victims"

    # first task that was not there before the fault
    if [ -z "$launched" ]; then
      now_tasks=$(running_tasks)
      new=$(comm -13 <(sort <<< "$before_tasks") <(sort <<< "$now_tasks") | head -1)
      if [ -n "$new" ]; then
        launched=1
        log replacement_launched "task=${new##*/}"
      fi
    fi

    healthy=$(grep -c ' healthy$' <<< "$states" || true)
    if [ "${#gone[@]}" -eq "$count" ] && [ -n "$launched" ] && [ "$healthy" -ge "$before_healthy" ]; then
      log capacity_restored "healthy=$healthy"
      break
    fi

    if (( ($(epoch_ms) - T0) / 1000 > timeout )); then
      log watch_timeout "healthy=$healthy of $before_healthy"
      break
    fi
    sleep 2
  done
}

# ---------------------------------------------------------------- reboot-redis

reboot_redis() {
  local id status seen_down=""
  id=$(tfout redis_cluster_id)

  T0=$(epoch_ms)
  log fault_start "reboot redis $id"
  aws elasticache reboot-cache-cluster --cache-cluster-id "$id" --cache-node-ids-to-reboot 0001 >/dev/null
  log injected "redis=$id"

  while :; do
    status=$(aws elasticache describe-cache-clusters --cache-cluster-id "$id" --show-cache-node-info \
      --query 'CacheClusters[0].CacheNodes[0].CacheNodeStatus' --output text)
    if [ "$status" != available ] && [ -z "$seen_down" ]; then
      seen_down=1
      log redis_down "status=$status"
    elif [ "$status" = available ] && [ -n "$seen_down" ]; then
      log redis_available ""
      break
    fi
    if (( ($(epoch_ms) - T0) / 1000 > timeout )); then
      log watch_timeout "status=$status"
      break
    fi
    sleep 2
  done
}

case "$action" in
  kill-tasks) kill_tasks ;;
  reboot-redis) reboot_redis ;;
  *) usage ;;
esac

echo "events appended to $FAULT_LOG"
