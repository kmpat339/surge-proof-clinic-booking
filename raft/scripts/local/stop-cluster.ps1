# Stop the nodes started by start-cluster.ps1. A node that is the leader hands
# leadership over first if it gets the chance; this script just stops them.
param([switch]$Quiet)
$root = Resolve-Path "$PSScriptRoot\..\..\.."
foreach ($i in 1..3) {
    $pidFile = Join-Path $root "raft\logs\n$i.pid"
    if (Test-Path $pidFile) {
        $id = Get-Content $pidFile
        Stop-Process -Id $id -Force -ErrorAction SilentlyContinue
        Remove-Item $pidFile
        if (-not $Quiet) { Write-Host "stopped n$i (pid $id)" }
    }
}
