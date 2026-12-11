# Start a 3-node Raft cluster on this machine (Windows PowerShell).
#
#   .\raft\scripts\local\start-cluster.ps1 -Clean            # fresh data
#   .\raft\scripts\local\start-cluster.ps1 -Extra "-fast-path=false -election-timeout 1s"
#
# Builds raftnode.exe, loadgen.exe and raftcheck.exe in the repo root, starts
# n1..n3 in the background (logs in .\logs), and prints each node's status.
# Stop them with .\raft\scripts\local\stop-cluster.ps1.
param(
    [string]$Extra = "",
    [switch]$Clean
)
$ErrorActionPreference = "Stop"
$root = Resolve-Path "$PSScriptRoot\..\..\.."
Set-Location $root

go build -o raftnode.exe ./raft/cmd/raftnode
go build -o loadgen.exe ./raft/cmd/loadgen
go build -o raftcheck.exe ./raft/cmd/raftcheck

& "$PSScriptRoot\stop-cluster.ps1" -Quiet
if ($Clean) {
    Remove-Item -Recurse -Force d1, d2, d3 -ErrorAction SilentlyContinue
}
New-Item -ItemType Directory -Force logs | Out-Null

$rp = "n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103"
$ap = "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
foreach ($i in 1..3) {
    $nodeArgs = @("-admin", "-id", "n$i", "-data", "d$i",
        "-raft-listen", "127.0.0.1:710$i", "-api-listen", "127.0.0.1:700$i",
        "-raft-peers", $rp, "-api-peers", $ap) + ($Extra -split ' ' | Where-Object { $_ })
    $p = Start-Process -FilePath ".\raftnode.exe" -ArgumentList $nodeArgs -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "logs\n$i.log" -RedirectStandardError "logs\n$i.err"
    $p.Id | Set-Content "logs\n$i.pid"
}

Start-Sleep -Seconds 2
foreach ($port in 7001..7003) {
    try {
        Invoke-RestMethod "http://127.0.0.1:$port/status" | Select-Object id, role, term, leader, commit, bin_addr
    } catch {
        Write-Host "node on port $port is not answering yet (see logs\)"
    }
}
Write-Host ""
Write-Host "RAFT_NODES = 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
Write-Host "try:  .\loadgen.exe run -target raft -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 -workload concentrated -seed-first -workers 32,64 -stage 15s"
