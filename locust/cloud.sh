#!/usr/bin/env bash
# Entry point of the in-region load generator (an ECS task started by ./setup.sh loadtest).
# Runs one test with run.sh (same arguments), then uploads its results folder to
# s3://$RESULTS_BUCKET/runs/<name>-<UTC>/, where ./setup.sh loadtest downloads it from.
# The last line it prints is "RESULTS s3://..." so the wizard knows where to look.
set -uo pipefail
export RESULTS_ROOT=/tmp/results
mkdir -p "$RESULTS_ROOT"

/mnt/locust/run.sh "$@"
status=$?

# the one folder run.sh just wrote (each task runs a single test)
run_dir="$(find "$RESULTS_ROOT" -mindepth 1 -maxdepth 1 -type d | head -1)"
if [ -z "$run_dir" ]; then
  echo "no results folder was written" >&2
  exit "$status"
fi
key="runs/$(basename "$run_dir")"
if python3 /mnt/locust/upload.py "$run_dir" "${RESULTS_BUCKET:?RESULTS_BUCKET not set}" "$key"; then
  echo "RESULTS s3://$RESULTS_BUCKET/$key"
else
  echo "upload to s3://$RESULTS_BUCKET/$key failed" >&2
  status=1
fi
exit "$status"
