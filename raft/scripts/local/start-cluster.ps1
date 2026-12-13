# Start a 3-node Raft cluster on this machine (Windows PowerShell).
#
#   .\raft\scripts\local\start-cluster.ps1 -Clean            # fresh data
#   .\raft\scripts\local\start-cluster.ps1 -Extra "-fast-path=false -election-timeout 1s"
#
# Builds raftnode.exe, loadgen.exe and raftcheck.exe into raft\bin, starts
# n1..n3 in the background (data in raft\data, logs in raft\logs), and prints
# each node's status.
# Stop them with .\raft\scripts\local\stop-cluster.ps1.
param(
    [string]$Extra = "",
    [switch]$Clean
)
$ErrorActionPreference = "Stop"
$root = Resolve-Path "$PSScriptRoot\..\..\.."
Set-Location $root

go build -o raft/bin/raftnode.exe ./raft/cmd/raftnode
go build -o raft/bin/loadgen.exe ./raft/cmd/loadgen
go build -o raft/bin/raftcheck.exe ./raft/cmd/raftcheck

& "$PSScriptRoot\stop-cluster.ps1" -Quiet
if ($Clean) {
    Remove-Item -Recurse -Force raft\data\d1, raft\data\d2, raft\data\d3 -ErrorAction SilentlyContinue
}
New-Item -ItemType Directory -Force raft\logs, raft\data | Out-Null

$rp = "n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103"
$ap = "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"
foreach ($i in 1..3) {
    $nodeArgs = @("-admin", "-id", "n$i", "-data", "raft\data\d$i",
        "-raft-listen", "127.0.0.1:710$i", "-api-listen", "127.0.0.1:700$i",
        "-raft-peers", $rp, "-api-peers", $ap) + ($Extra -split ' ' | Where-Object { $_ })
    $p = Start-Process -FilePath ".\raft\bin\raftnode.exe" -ArgumentList $nodeArgs -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "raft\logs\n$i.log" -RedirectStandardError "raft\logs\n$i.err"
    $p.Id | Set-Content "raft\logs\n$i.pid"
}

Start-Sleep -Seconds 2
foreach ($port in 7001..7003) {
    try {
        Invoke-RestMethod "http://127.0.0.1:$port/status" | Select-Object id, role, term, leader, commit, bin_addr
    } catch {
        Write-Host "node on port $port is not answering yet (see raft\logs\)"
    }
}
Write-Host ""
Write-Host "RAFT_NODES = 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"
Write-Host "try:  .\raft\bin\loadgen.exe run -target raft -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 -workload concentrated -seed-first -workers 32,64 -stage 15s"
