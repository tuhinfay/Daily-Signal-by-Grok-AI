@echo off
setlocal EnableExtensions
cd /d "%~dp0"
set "DAILY_SIGNAL_ROOT=%~dp0"

echo Stopping all Daily Signal server processes for this project...

powershell -NoProfile -ExecutionPolicy Bypass -Command "$ErrorActionPreference='SilentlyContinue'; $root=[IO.Path]::GetFullPath($env:DAILY_SIGNAL_ROOT).TrimEnd('\'); $all=Get-CimInstance Win32_Process; $targets=@($all | Where-Object { $_.CommandLine -and $_.CommandLine -match '(?i)-m\s+uvicorn\s+api:app' -and $_.CommandLine.IndexOf($root,[StringComparison]::OrdinalIgnoreCase) -ge 0 }); if(-not $targets){Write-Output 'No matching Daily Signal server process was found.'}else{foreach($p in $targets){Write-Output ('Stopping Daily Signal process tree PID '+$p.ProcessId); & taskkill.exe /PID $p.ProcessId /T /F | Out-Host}; Start-Sleep -Seconds 2}; foreach($f in @((Join-Path $root 'logs\server.pid'),(Join-Path $root 'runtime.pid'))){if(Test-Path $f){Remove-Item $f -Force}}; $left=Get-NetTCPConnection -LocalPort 8083 -State Listen; if($left){$ownerIds=@($left|Select-Object -ExpandProperty OwningProcess -Unique); $ownerRows=$all|Where-Object {$_.ProcessId -in $ownerIds}; Write-Output 'WARNING: Port 8083 is still listening; no unrelated process was killed.'; $ownerRows|Select-Object ProcessId,Name,CommandLine|Format-Table -Wrap; exit 2}else{Write-Output 'Daily Signal stopped. Port 8083 is free.'; exit 0}"
set "STOP_RESULT=%ERRORLEVEL%"

if not "%STOP_RESULT%"=="0" (
  echo.
  echo WARNING: The server may still be running, or port 8083 belongs to another app.
  echo Check Task Manager and logs before starting again.
  pause
  exit /b %STOP_RESULT%
)

echo Done.
endlocal
exit /b 0
