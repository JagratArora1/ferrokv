# The full check for Windows PowerShell 5.1: the same steps CI runs.
#   powershell -ExecutionPolicy Bypass -File scripts\check.ps1
# Pass -SkipAges to skip the crate-age gate when offline.
param([switch]$SkipAges)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
# Puts cargo on PATH and, on the Windows GNU toolchain, sets up the dlltool
# stand-in (docs/DECISIONS.md D-010).
. (Join-Path $PSScriptRoot "windows-gnu\env.ps1")

function Invoke-Step([string]$Label, [scriptblock]$Command) {
    Write-Host "==> $Label"
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "step failed: $Label (exit $LASTEXITCODE)" }
}

if (-not $SkipAges) {
    Invoke-Step "crate ages (>= 14 days)" { python scripts\check_crate_ages.py --days 14 }
    Invoke-Step "crate ages of the fuzz crate" { python scripts\check_crate_ages.py --days 14 --lockfile fuzz\Cargo.lock }
}
Invoke-Step "site matches docs/PLAN.md (scripts/check_site.py)" { python scripts\check_site.py }
Invoke-Step "cargo fmt --all --check" { cargo fmt --all --check }
Invoke-Step "cargo fmt of the fuzz crate" { cargo fmt --manifest-path fuzz/Cargo.toml --check }
Invoke-Step "cargo clippy --workspace --all-targets --locked -- -D warnings" { cargo clippy --workspace --all-targets --locked -- -D warnings }
Invoke-Step "cargo test --workspace --locked" { cargo test --workspace --locked }
Invoke-Step "cargo build --workspace --locked" { cargo build --workspace --locked }
Write-Host "==> all checks passed"
