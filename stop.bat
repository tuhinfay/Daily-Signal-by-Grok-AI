@echo off
setlocal EnableExtensions
cd /d "%~dp0"

echo Stopping Daily Signal on port 8083...

powershell -NoProfile -ExecutionPolicy Bypass -Command "$root=[IO.Path]::GetFullPath('%~dp0'); $expected=[IO.Path]::GetFullPath((Join-Path $root '.venv\Scripts\python.exe')); $listeners=Get-NetTCPConnection -LocalPort 8083 -State Listen -ErrorAction SilentlyContinue; if(-not $listeners){Write-Output 'Daily Signal is not listening on port 8083.'; exit 0}; $stopped=$false; foreach($listener in $listeners){$pidToCheck=[int]$listener.OwningProcess; for($i=0; $i -lt 10 -and $pidToCheck -gt 0; $i++){ $p=Get-CimInstance Win32_Process -Filter ('ProcessId = '+$pidToCheck) -ErrorAction SilentlyContinue; if(-not $p){break}; $exe=''; try{$exe=[IO.Path]::GetFullPath([string]$p.ExecutablePath)}catch{}; $cmd=[string]$p.CommandLine; if($exe -ieq $expected -and $cmd -match '(?i)-m\s+uvicorn\s+api:app' -and $cmd -match '(?i)--port\s+8083'){ Write-Output ('Verified this project launcher PID '+$p.ProcessId); & taskkill.exe /PID $p.ProcessId /T /F; if($LASTEXITCODE -ne 0){exit $LASTEXITCODE}; $stopped=$true; break }; $pidToCheck=[int]$p.ParentProcessId }; }; if(-not $stopped){Write-Output 'Safety check: port 8083 is owned by a process that does not match this project. Nothing was stopped.'; exit 3}; Start-Sleep -Seconds 1; $remaining=Get-NetTCPConnection -LocalPort 8083 -State Listen -ErrorAction SilentlyContinue; if($remaining){Write-Output 'Stop requested, but port 8083 is still listening. Check the process tree.'; exit 4}; Write-Output 'Daily Signal stopped successfully; port 8083 is free.'; exit 0"
set "STOP_RESULT=%ERRORLEVEL%"
if not "%STOP_RESULT%"=="0" (
  echo Stop failed or safety check prevented stopping another application.
)
echo Done.
endlocal & exit /b %STOP_RESULT%
