#!/usr/bin/env bash
# Smoke test for a running booking service: checks every endpoint and the hold
# rules in a few seconds, so a broken deploy is caught before an experiment.
#
#   scripts/smoke.sh http://localhost:8080        # laptop
#   scripts/smoke.sh http://<alb-dns-name>        # AWS, after ./setup.sh deploy
#
# It books one real slot (patient "smoke-<time>"), picked from the open list,
# so it can be re-run. Needs curl and jq. Exits 1 if any check fails.
# Run it with HOLD_MODE=conditional (the default): naive and lock modes don't
# handle retries, so the "retry with same key" checks fail there by design.
set -u

BASE="${1:-http://localhost:8080}"
CLINIC="${CLINIC:-clinic-1}"
TYPE="${TYPE:-covid-vaccine}"
RUN="smoke-$(date +%s)"   # unique per run, so its bookings are easy to spot
FAILS=0

# check NAME GOT WANT: print a tick or a cross, and count failures
check() {
  if [ "$2" = "$3" ]; then
    echo "✅ $1"
  else
    echo "❌ $1 (got $2, want $3)"
    FAILS=$((FAILS + 1))
  fi
}

# post PATH KEY BODY: POST JSON, print "<status> <body>" on one line
post() {
  local key_header=()
  [ -n "$2" ] && key_header=(-H "Idempotency-Key: $2")
  # ${arr[@]+"${arr[@]}"} expands to nothing when the array is empty; a plain
  # "${arr[@]}" errors under set -u on macOS's built-in bash 3.2
  curl -s -w ' %{http_code}' -X POST "$BASE$1" -H 'Content-Type: application/json' ${key_header[@]+"${key_header[@]}"} -d "$3"
}

echo "smoke test against $BASE ($CLINIC, $TYPE, run $RUN)"

# 1. health
check "GET /health" "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/health")" 200

# 2. list open slots and pick the first one
LIST=$(curl -s -w ' %{http_code}' "$BASE/clinics/$CLINIC/slots?type=$TYPE")
check "GET open slots" "${LIST##* }" 200            # ${VAR##* } = text after the last space = status code
SLOT=$(echo "${LIST% *}" | jq -r '.[0].slot_id // empty')   # ${VAR% *} = everything before it = JSON body
if [ -z "$SLOT" ]; then
  echo "❌ no open $TYPE slots at $CLINIC (seed the table first)"
  exit 1
fi
echo "   using slot $SLOT"

HOLD_BODY="{\"clinic_id\":\"$CLINIC\",\"slot_id\":\"$SLOT\",\"patient_id\":\"$RUN-p1\"}"
OTHER_BODY="{\"clinic_id\":\"$CLINIC\",\"slot_id\":\"$SLOT\",\"patient_id\":\"$RUN-p2\"}"

# 3. hold, then retry with the same key: same receipt, same expiry (no timer reset)
R=$(post /holds "$RUN-key1" "$HOLD_BODY")
check "hold" "${R##* }" 201
EXP1=$(echo "${R% *}" | jq -r .expires_at)
sleep 0.2
R=$(post /holds "$RUN-key1" "$HOLD_BODY")
check "retry with same key" "${R##* }" 201
check "retry keeps the original expiry" "$(echo "${R% *}" | jq -r .expires_at)" "$EXP1"

# 4. another patient can't take it
R=$(post /holds "$RUN-key2" "$OTHER_BODY")
check "other patient gets slot_taken" "${R##* }" 409

# 5. confirm, then confirm again (a retry after a lost reply)
check "confirm" "$(post /holds/confirm "" "$HOLD_BODY" | awk '{print $NF}')" 200
check "confirm again" "$(post /holds/confirm "" "$HOLD_BODY" | awk '{print $NF}')" 200

# 6. a booked slot can't be released
check "release a booked slot" "$(post /holds/release "" "$HOLD_BODY" | awk '{print $NF}')" 410

# 7. metrics exist for the dashboard. On AWS /metrics is deliberately not reachable
#    through the load balancer (Prometheus scrapes it inside the private network),
#    so a 404 there means "hidden", not "broken"
M=$(curl -s -w ' %{http_code}' "$BASE/metrics")
if [ "${M##* }" = 404 ]; then
  echo "⏭️  /metrics not reachable here (404, normal on AWS), skipped"
elif echo "$M" | grep -q '^booking_operations_total'; then
  check "/metrics has booking_operations_total" yes yes
else
  check "/metrics has booking_operations_total" no yes
fi

if [ "$FAILS" -gt 0 ]; then
  echo "$FAILS check(s) failed"
  exit 1
fi
echo "all checks passed"
