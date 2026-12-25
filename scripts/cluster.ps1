# Runs a local 3-node cluster until Ctrl+C (Windows PowerShell 5.1).
#   powershell -ExecutionPolicy Bypass -File scripts\cluster.ps1
# Extra ferrokv-server flags go at the end, e.g. ... cluster.ps1 --redirect
# Clients: 127.0.0.1:7001-7003. Peers: 127.0.0.1:7101-7103.
# Data and logs live in data\cluster\<id>; delete data\cluster to start over.
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
. (Join-Path $PSScriptRoot "windows-gnu\env.ps1")

cargo build --release --locked -p ferrokv-server
if ($LASTEXITCODE -ne 0) { throw "build failed (exit $LASTEXITCODE)" }
$target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { "target" }
$bin = Join-Path $target "release\ferrokv-server.exe"

$nodes = @()
try {
    foreach ($id in 1..3) {
        $peers = (1..3 | Where-Object { $_ -ne $id } | ForEach-Object { "$_=127.0.0.1:710$_" }) -join ","
        $dir = "data\cluster\$id"
        New-Item -ItemType Directory -Force $dir | Out-Null
        $flags = @(
            "--node-id", $id, "--listen", "127.0.0.1:700$id", "--peer-listen", "127.0.0.1:710$id",
            "--peers", $peers, "--cluster-id", "local", "--data-dir", "$dir\store"
        ) + $args
        # tracing writes to standard output. Each start replaces the old log.
        $node = Start-Process -FilePath $bin -ArgumentList $flags -NoNewWindow -PassThru `
            -RedirectStandardOutput "$dir\node.log" -RedirectStandardError "$dir\node.err.log"
        $nodes += $node
        Write-Host "node ${id}: pid $($node.Id), clients 127.0.0.1:700$id, log $dir\node.log"
    }
    Write-Host "Ctrl+C stops the cluster."
    $nodes | Wait-Process
}
finally {
    # A hard stop is safe: acknowledged writes are in the WAL.
    $nodes | Where-Object { -not $_.HasExited } | Stop-Process -Force
}
