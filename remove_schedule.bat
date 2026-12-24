@echo off
chcp 65001 >nul
setlocal

set "TASK_NAME=MarketDataCollector"
echo [INFO] Removing scheduled task: %TASK_NAME%

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "if (Get-ScheduledTask -TaskName '%TASK_NAME%' -ErrorAction SilentlyContinue) { " ^
    "    Unregister-ScheduledTask -TaskName '%TASK_NAME%' -Confirm:$false; " ^
    "    Write-Host '[OK] Task removed.' " ^
    "} else { " ^
    "    Write-Host '[INFO] Task is not registered.' " ^
    "}"

if errorlevel 1 (
    echo [ERROR] Could not remove the task.
    exit /b 1
)

exit /b 0
