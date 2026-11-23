# Dot-source this from PowerShell before running cargo on Windows:
#   . .\scripts\windows-gnu\env.ps1
#
# Same purpose as env.sh: on the x86_64-pc-windows-gnu toolchain without
# MinGW-w64 binutils, point rustc at dlltool.cmd (rust-lld based) so crates
# that use raw-dylib build. See docs/DECISIONS.md (D-010). No-op elsewhere.
$env:Path = "$env:USERPROFILE\.cargo\bin;$env:Path"
$ferrokvHost = (rustc -vV | Select-String -Pattern "^host: (.+)$").Matches.Groups[1].Value
$haveBinutils = (Get-Command dlltool -ErrorAction SilentlyContinue) -and (Get-Command as -ErrorAction SilentlyContinue)
if ($ferrokvHost -eq "x86_64-pc-windows-gnu" -and -not $haveBinutils) {
    $tool = (Resolve-Path (Join-Path $PSScriptRoot "dlltool.cmd")).Path -replace "\\", "/"
    if ($tool.Contains(" ")) {
        Write-Warning "env.ps1: the repo path contains a space; move the repo (rustflags are space-separated)"
    } else {
        $env:CARGO_TARGET_X86_64_PC_WINDOWS_GNU_RUSTFLAGS = "-C dlltool=$tool"
    }
}
