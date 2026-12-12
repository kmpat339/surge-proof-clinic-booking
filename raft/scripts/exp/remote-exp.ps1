# Start run-exp.sh on the first load generator from Windows PowerShell (needs
# the AWS CLI and Terraform). The run continues on the load generator after
# this returns; results go to S3 as they finish.
#
#   .\raft\scripts\exp\remote-exp.ps1 ratio coldsurge gray        # start these phases
#   $env:QUICK=1; .\raft\scripts\exp\remote-exp.ps1 gray          # short dry run first (then: Remove-Item env:QUICK)
#   $env:PG_URL = terraform -chdir=raft/deploy/terraform output -raw aurora_url
#   $env:PG_NAME = "aurora"; $env:PG_COST = "0.146"; .\raft\scripts\exp\remote-exp.ps1 ratio
#   .\raft\scripts\exp\remote-exp.ps1 -Log                        # the running experiment's log
#   .\raft\scripts\exp\remote-exp.ps1 -Fetch                      # copy every result to .\raft\results\
#
# Tuning variables from run-exp.sh's header (RATIOS, FO_TRIALS, GRAY_FAULTS,
# REPS...) are passed through when set as environment variables.
param([switch]$Log, [switch]$Fetch, [Parameter(ValueFromRemainingArguments = $true)][string[]]$Phases)
$ErrorActionPreference = "Stop"
$Root = (Resolve-Path "$PSScriptRoot\..\..\..").Path
$TF = Join-Path $Root "raft\deploy\terraform"
$Region = if ($env:AWS_REGION) { $env:AWS_REGION } else { "us-east-1" }
$Bucket = terraform "-chdir=$TF" output -raw results_bucket
$LG = (terraform "-chdir=$TF" output -json loadgen | ConvertFrom-Json).instance_ids[0]

function Invoke-Ssm([string]$Command) {
  # aws writes progress and waiter messages to stderr; in Windows PowerShell 5
  # that is a terminating error under "Stop", so relax it for these calls.
  $prev = $ErrorActionPreference
  $ErrorActionPreference = "Continue"
  try {
    $params = Join-Path $env:TEMP "ssm-params.json"
    @{ commands = @($Command) } | ConvertTo-Json -Compress | Set-Content -Encoding ascii $params
    $cid = aws ssm send-command --region $Region --instance-ids $LG --document-name AWS-RunShellScript `
      --parameters "file://$params" --query Command.CommandId --output text
    if (-not $cid) { throw "ssm send-command failed (is the load generator up and registered with SSM?)" }
    aws ssm wait command-executed --region $Region --command-id $cid --instance-id $LG 2>&1 | Out-Null
    $r = aws ssm get-command-invocation --region $Region --command-id $cid --instance-id $LG --output json | ConvertFrom-Json
    if ($r.StandardOutputContent) { Write-Host $r.StandardOutputContent }
    if ($r.Status -ne "Success") { Write-Host "[$($r.Status)] $($r.StandardErrorContent)" }
  } finally { $ErrorActionPreference = $prev }
}

if ($Log) { Invoke-Ssm 'tail -n 60 "$(ls -t /results/exp-*.log | head -1)"'; return }
if ($Fetch) {
  aws s3 sync "s3://$Bucket/" (Join-Path $Root "raft\results") --exclude "scripts/*"
  Write-Host "results in $(Join-Path $Root 'raft\results')"; return
}

$Stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMdd-HHmmss")
foreach ($f in "lib.sh", "run-exp.sh") {
  aws s3 cp (Join-Path $Root "raft\scripts\exp\$f") "s3://$Bucket/scripts/exp/$f" --only-show-errors
}
$envs = "STAMP=$Stamp RAFT_COST=$(terraform "-chdir=$TF" output -raw raft_hourly_cost)"
if ($env:PG_URL) { $envs += " DATABASE_URL='$($env:PG_URL)'" }
$names = "PG_NAME PG_COST QUICK REPS RATIO_RATE RATIO_STAGE RATIO_WARMUP RATIOS RATIO_WORKLOADS RATIO_BACKENDS SURGE SURGE_STAGE WARM_WRITES " +
  "GRAY_RATE GRAY_BEFORE GRAY_FAULT GRAY_AFTER GRAY_FAULTS FO_TIMEOUTS FO_TRIALS FO_JITTER_S FO_JITTER FO_JITTER_DELAY " +
  "CU_OUTAGES CU_RATE BATCHES BATCH_RATES BATCH_STAGE DISK SNAP_STATES SNAP_RATE SNAP_STAGE MR_RATES MR_STAGE MR_SLOTS MR_MIX SOAK_MIN SOAK_RATE SOAK_SLOTS BATCH_SLOTS"
foreach ($k in $names.Split(" ")) {
  $v = [Environment]::GetEnvironmentVariable($k)
  if ($v) { $envs += " $k='$v'" }
}
# systemd-run, not nohup: SSM stops a command's whole process tree after its
# 1-hour execution timeout, which killed earlier runs mid-way.
$cmd = "mkdir -p /opt/exp && aws s3 cp s3://$Bucket/scripts/exp/ /opt/exp/ --recursive --only-show-errors && sed -i 's/\r$//' /opt/exp/*.sh && chmod +x /opt/exp/*.sh && " +
  "systemd-run --unit=exp-$Stamp --collect --quiet --setenv=HOME=/root /bin/bash -c `"env $envs /opt/exp/run-exp.sh $($Phases -join ' ') > /results/exp-$Stamp.log 2>&1`" && echo started"
Invoke-Ssm $cmd
Write-Host "experiments $($Phases -join ' ') started on $LG; results: s3://$Bucket/$Stamp/"
Write-Host "  follow:  .\raft\scripts\exp\remote-exp.ps1 -Log"
Write-Host "  fetch:   .\raft\scripts\exp\remote-exp.ps1 -Fetch   then   python raft\scripts\exp\analyze.py raft\results\$Stamp"
