$ErrorActionPreference = "Stop"
$logDir = Join-Path $PSScriptRoot "..\logs"
if (-not (Test-Path -LiteralPath $logDir)) {
    New-Item -ItemType Directory -Path $logDir -Force | Out-Null
}
$maxBytes = 10MB
$keep = 5
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
foreach ($name in @("server.log", "server-error.log")) {
    $path = Join-Path $logDir $name
    if (-not (Test-Path -LiteralPath $path)) { continue }
    $item = Get-Item -LiteralPath $path
    if ($item.Length -lt $maxBytes) { continue }
    $archive = Join-Path $logDir ($name + "." + $stamp + ".bak")
    Move-Item -LiteralPath $path -Destination $archive -Force
    Get-ChildItem -LiteralPath $logDir -Filter ($name + ".*.bak") -File |
        Sort-Object LastWriteTimeUtc -Descending |
        Select-Object -Skip $keep |
        Remove-Item -Force
}
