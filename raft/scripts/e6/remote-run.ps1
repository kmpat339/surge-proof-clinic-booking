# Windows PowerShell version of remote-run.sh: run run-e6.sh (the E6 matrix)
# on the first load generator over SSM. It keeps running there after this
# returns; results go to S3.
#
#   .\raft\scripts\e6\remote-run.ps1 steady open surge faults
#   $env:PG_URL = terraform -chdir=raft/deploy/terraform output -raw aurora_url
#   $env:PG_NAME = "aurora"; $env:PG_COST = "0.146"; .\raft\scripts\e6\remote-run.ps1 steady
#   .\raft\scripts\e6\remote-run.ps1 -Log        # the running matrix's log
#   .\raft\scripts\e6\remote-run.ps1 -Fetch      # results to .\raft\results\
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

if ($Log) { Invoke-Ssm 'tail -n 60 "$(ls -t /results/e6-*.log | head -1)"'; return }
if ($Fetch) { aws s3 sync "s3://$Bucket/" (Join-Path $Root "raft\results") --exclude "scripts/*"; return }

aws s3 cp (Join-Path $Root "raft\scripts\e6\run-e6.sh") "s3://$Bucket/scripts/run-e6.sh" --only-show-errors
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMdd-HHmmss")
$envs = "RAFT_COST=$(terraform "-chdir=$TF" output -raw raft_hourly_cost)"
if ($env:PG_URL) { $envs += " DATABASE_URL='$($env:PG_URL)'" }
foreach ($k in "PG_NAME", "PG_COST", "STAGE", "WARMUP", "WORKERS", "RATES", "SURGE", "WINDOW") {
  $v = [Environment]::GetEnvironmentVariable($k)
  if ($v) { $envs += " $k='$v'" }
}
# systemd-run, not nohup: SSM stops a command's whole process tree after its
# 1-hour execution timeout, which killed earlier runs mid-way.
$cmd = "aws s3 cp s3://$Bucket/scripts/run-e6.sh /usr/local/bin/run-e6.sh --only-show-errors && sed -i 's/\r$//' /usr/local/bin/run-e6.sh && chmod +x /usr/local/bin/run-e6.sh && " +
  "systemd-run --unit=e6-$stamp --collect --quiet --setenv=HOME=/root /bin/bash -c `"env $envs /usr/local/bin/run-e6.sh $($Phases -join ' ') > /results/e6-$stamp.log 2>&1`" && echo started"
Invoke-Ssm $cmd
Write-Host "E6 $($Phases -join ' ') started on $LG. Follow: .\raft\scripts\e6\remote-run.ps1 -Log ; results: .\raft\scripts\e6\remote-run.ps1 -Fetch"
