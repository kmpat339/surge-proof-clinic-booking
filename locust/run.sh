#!/usr/bin/env bash
# Run one load test headless and keep everything it produced in one folder.
#
#   locust/run.sh --host http://<alb> --name E1-4tasks-spread --shape step
#   locust/run.sh --host http://<alb> --name E5-F1 --shape spike -e SPIKE_PEAK=400
#   locust/run.sh --host http://localhost:8080 --name dev --users 20 --time 1m
#
# Options
#   --host URL          booking API base URL (required); "alb" = the deployed stack's ALB
#   --name NAME         run name; results go to results/local/<NAME>-<UTC time>/
#   --shape S           step | spike | ramp | none (default none: use --users/--rate/--time)
#   --users N --rate R  users and spawn rate per second, for --shape none (default 20, 5)
#   --time T            run time for --shape none, e.g. 90s, 5m (default 2m)
#   --class C           user classes, e.g. Patient (default) or "Patient Browser"
#   --workload W        spread (default) | concentrated
#   --processes N       Locust worker processes on this machine (default 1; -1 = one per core)
#   -e KEY=VALUE        any other setting (README.md lists them), repeatable
#
# The slot table's size (SEED_CLINICS, SEED_SLOTS_PER_TYPE, SEED_TYPES) comes from the last
# ./setup.sh seed (.clinic/seed.json); -e overrides it.
#
# Results folder: locust_stats.csv, locust_stats_history.csv, locust_failures.csv,
# report.html, history/*.jsonl (one line per request), stages.csv, steps.csv and
# summary.json (step shape), locust.log, run.json (the exact settings of this run).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"

host="" name="run" shape="none" users=20 rate=5 runtime="2m" classes="Patient" workload="spread" processes=1
extra=()
while [ $# -gt 0 ]; do
  case "$1" in
    --host) host="$2"; shift 2 ;;
    --name) name="$2"; shift 2 ;;
    --shape) shape="$2"; shift 2 ;;
    --users) users="$2"; shift 2 ;;
    --rate) rate="$2"; shift 2 ;;
    --time) runtime="$2"; shift 2 ;;
    --class) classes="$2"; shift 2 ;;
    --workload) workload="$2"; shift 2 ;;
    --processes) processes="$2"; shift 2 ;;
    -e) extra+=("$2"); shift 2 ;;
    -h|--help) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option $1 (--help lists them)" >&2; exit 2 ;;
  esac
done

if [ "$host" = alb ]; then
  host="$(terraform -chdir="$REPO/infra/terraform" output -raw alb_url)"
fi
[ -n "$host" ] || { echo "--host is required (or --host alb for the deployed stack)" >&2; exit 2; }

started="$(date -u +%Y%m%dT%H%M%SZ)"
# RESULTS_ROOT: where run folders go (the in-region task writes to /tmp/results, then uploads)
out="${RESULTS_ROOT:-$REPO/results/local}/$name-$started"
mkdir -p "$out/history"

# the slot table's size from the last ./setup.sh seed, unless -e sets it: the test must
# ask for clinics, types and slots that exist
seedenv=()
seedfile="$REPO/.clinic/seed.json"
seedval() {  # "key": "text" or "key": 123
  sed -n -e "s/^ *\"$1\": *\"\([^\"]*\)\".*/\1/p" -e "s/^ *\"$1\": *\([0-9][0-9]*\).*/\1/p" "$seedfile" | head -1
}
if [ -f "$seedfile" ]; then
  [[ " ${extra[*]} " == *" SEED_CLINICS="* ]] || seedenv+=("SEED_CLINICS=$(seedval clinics)")
  [[ " ${extra[*]} " == *" SEED_SLOTS_PER_TYPE="* ]] || seedenv+=("SEED_SLOTS_PER_TYPE=$(seedval slots_per_type)")
  [[ " ${extra[*]} " == *" SEED_TYPES="* ]] || seedenv+=("SEED_TYPES=$(seedval types)")
  echo "slot table seeded with: ${seedenv[*]} (from .clinic/seed.json)"
fi
# inside AWS (./setup.sh loadtest) the size comes in as environment: record it in run.json too
for k in SEED_CLINICS SEED_SLOTS_PER_TYPE SEED_TYPES; do
  if [ -n "${!k:-}" ] && [[ " ${seedenv[*]} ${extra[*]} " != *" $k="* ]]; then
    seedenv+=("$k=${!k}")
  fi
done

# settings every worker reads (clinic/config.py, clinic/shapes.py)
envs=("SHAPE=$shape" "WORKLOAD=$workload" "HISTORY_DIR=$out/history" "RESULTS_DIR=$out" "${seedenv[@]}" "${extra[@]}")

args=(--headless --host "$host" --csv "$out/locust" --csv-full-history --html "$out/report.html" --only-summary)
if [ "$processes" != 1 ]; then
  args+=(--processes "$processes")  # several worker processes on this machine
fi
if [ "$shape" = none ]; then
  args+=(-u "$users" -r "$rate" -t "$runtime")
fi
read -r -a classlist <<< "$classes"

# record exactly what ran, so any result can be explained and rerun
commit="${COMMIT:-$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)}"
{
  printf '{\n  "name": "%s",\n  "started_utc": "%s",\n  "host": "%s",\n  "shape": "%s",\n' "$name" "$started" "$host" "$shape"
  printf '  "classes": "%s",\n  "workload": "%s",\n  "commit": "%s",\n' "$classes" "$workload" "$commit"
  if [ "$shape" = none ]; then printf '  "users": %s,\n  "rate": %s,\n  "time": "%s",\n' "$users" "$rate" "$runtime"; fi
  printf '  "env": ['
  for i in "${!envs[@]}"; do [ "$i" -gt 0 ] && printf ', '; printf '"%s"' "${envs[$i]}"; done
  printf ']\n}\n'
} > "$out/run.json"

echo "$(date -u +%FT%TZ) start $name → $out"
if command -v locust >/dev/null 2>&1; then
  ( cd "$HERE" && env "${envs[@]}" locust -f locustfile.py "${args[@]}" "${classlist[@]}" ) 2>&1 | tee "$out/locust.log"
else
  # no local Locust: same version in Docker; host network so localhost URLs work
  dockerenv=(); for e in "${envs[@]}"; do dockerenv+=(-e "$e"); done
  docker run --rm --network host -u "$(id -u):$(id -g)" -v "$HERE:/mnt/locust:ro" -v "$out:$out" "${dockerenv[@]}" \
    -w /mnt/locust locustio/locust:2.47.0 -f locustfile.py "${args[@]}" "${classlist[@]}" 2>&1 | tee "$out/locust.log"
fi
status=${PIPESTATUS[0]}
echo "$(date -u +%FT%TZ) end $name (exit $status) → $out"
[ -f "$out/summary.json" ] && grep -A8 '"max_sustainable"' "$out/summary.json" | head -10
exit "$status"
