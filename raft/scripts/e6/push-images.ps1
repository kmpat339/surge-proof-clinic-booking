# Windows PowerShell version of push-images.sh: build the raft-node, loadgen
# and booking-api images for the stack's CPU and push them to its ECR repos.
# Needs Docker Desktop (buildx) and the AWS CLI. Run from the repo root after
# the ECR repositories exist (terraform apply -target=aws_ecr_repository.repo).
#
#   .\raft\scripts\e6\push-images.ps1                 # arm64 (Graviton), tag latest
#   .\raft\scripts\e6\push-images.ps1 -Arch amd64     # for arch = "x86_64"
param([string]$Arch = "arm64", [string]$Tag = "latest")
$ErrorActionPreference = "Stop"
$Root = (Resolve-Path "$PSScriptRoot\..\..\..").Path
$TF = Join-Path $Root "raft\deploy\terraform"
$Region = if ($env:AWS_REGION) { $env:AWS_REGION } else { "us-east-1" }
$ecr = terraform "-chdir=$TF" output -json ecr | ConvertFrom-Json
$registry = $ecr.'raft-node'.Split("/")[0]
# Through cmd: a PowerShell 5 pipe re-encodes the password and ECR answers
# "400 Bad Request".
cmd /c "aws ecr get-login-password --region $Region | docker login --username AWS --password-stdin $registry"
if ($LASTEXITCODE -ne 0) { throw "docker login to ECR failed" }

function Build([string]$Dockerfile, [string]$Image) {
  docker buildx build --platform "linux/$Arch" -f (Join-Path $Root $Dockerfile) -t "${Image}:$Tag" --push $Root
  if ($LASTEXITCODE -ne 0) { throw "build of $Image failed" }
}
Push-Location $Root
try {
  Build "raft\deploy\docker\Dockerfile.raftnode" $ecr.'raft-node'
  Build "raft\deploy\docker\Dockerfile.loadgen" $ecr.loadgen
  # The team's booking image pins GOARCH=amd64; build a copy for the stack's CPU.
  $tmp = Join-Path $Root ".Dockerfile.$Arch"
  (Get-Content (Join-Path $Root "Dockerfile")) -replace "GOARCH=amd64", "GOARCH=$Arch" | Set-Content -Encoding ascii $tmp
  try { Build ".Dockerfile.$Arch" $ecr.'booking-api' } finally { Remove-Item $tmp }
} finally { Pop-Location }
Write-Host "pushed $($ecr.'raft-node'):$Tag, $($ecr.loadgen):$Tag, $($ecr.'booking-api'):$Tag ($Arch)"
