#!/usr/bin/env bash
# Surge-proof clinic booking: deploy, run and tear down the AWS stack from one place.
#
#   ./setup.sh                 the welcome screen: deploy, status, settings, experiments, destroy
#   ./setup.sh deploy          create the stack, or update only what changed
#   ./setup.sh status          what is running, URLs, settings, cost
#   ./setup.sh --help          every mode and option
#
# The wizard is a Go program in infra/setup. This shim builds it into .clinic/bin (rebuilt
# when its sources change; Go's cache makes that quick) and runs it.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")" && pwd)

go_ok() {
  command -v go >/dev/null 2>&1 || return 1
  local v; v=$(go env GOVERSION 2>/dev/null) || return 1
  v=${v#go}
  local major=${v%%.*} rest=${v#*.}
  local minor=${rest%%[!0-9]*}
  [ "${major:-0}" -gt 1 ] || { [ "${major:-0}" -eq 1 ] && [ "${minor:-0}" -ge 22 ]; }
}

if ! go_ok; then
  cat >&2 <<'MSG'
./setup.sh needs Go 1.22 or later (the wizard is a Go program in infra/setup).
  macOS:  brew install go
  Linux:  https://go.dev/doc/install (or: sudo apt install golang / sudo snap install go --classic)
Then run ./setup.sh again.
MSG
  exit 1
fi

bin="$ROOT/.clinic/bin/clinic-setup"
mkdir -p "$ROOT/.clinic/bin" && chmod 700 "$ROOT/.clinic"
(cd "$ROOT/infra/setup" && go build -o "$bin" .)
CLINIC_ROOT="$ROOT" exec "$bin" "$@"
