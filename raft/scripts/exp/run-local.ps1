# The in-process experiments (no AWS, no cluster to start): escrow staleness
# and clock skew. Run from the repo root in PowerShell:
#
#   .\raft\scripts\exp\run-local.ps1            # both, about 5 minutes
#   python raft\scripts\exp\analyze.py raft\results\local
#
# Tune with $env:EXP_ESCROW_INTERVALS="20ms,100ms,1s,5s", EXP_ESCROW_DOSES,
# EXP_ESCROW_RATE, EXP_CLOCK_OFFSETS="100ms,1s,5s,-1s,-5s".
$ErrorActionPreference = "Stop"
$Root = (Resolve-Path "$PSScriptRoot\..\..\..").Path
$env:EXP_OUT = Join-Path $Root "raft\results\local"
Push-Location $Root
try {
  go test ./raft/client -run 'TestExp' -v -count=1 -timeout 60m
} finally {
  Pop-Location
  Remove-Item env:EXP_OUT
}
Write-Host "CSV files in $(Join-Path $Root 'raft\results\local'); now: python raft\scripts\exp\analyze.py raft\results\local"
