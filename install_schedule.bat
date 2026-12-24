@echo off
chcp 65001 >nul
setlocal

set "TASK_NAME=MarketDataCollector"
set "WORK_DIR=%~dp0"
if "%WORK_DIR:~-1%"=="\" set "WORK_DIR=%WORK_DIR:~0,-1%"
set "SCRIPT_PATH=%WORK_DIR%\collect.py"

for /f "delims=" %%I in ('where pythonw 2^>nul') do (
    set "PYTHONW_PATH=%%I"
    goto :found_pythonw
)

echo [ERROR] pythonw.exe not found. Is Python on PATH?
exit /b 1

:found_pythonw
echo [INFO] pythonw found: %PYTHONW_PATH%
echo [INFO] Installing task: %TASK_NAME% (every 6 hours, no window)

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "$action = New-ScheduledTaskAction -Execute '%PYTHONW_PATH%' -Argument '\"%SCRIPT_PATH%\"' -WorkingDirectory '%WORK_DIR%'; " ^
    "$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(5) -RepetitionInterval (New-TimeSpan -Hours 6); " ^
    "$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Hours 2) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries; " ^
    "$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited; " ^
    "Register-ScheduledTask -TaskName '%TASK_NAME%' -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Description 'Public exchange contract and funding data collector' -Force | Out-Null"

if errorlevel 1 (
    echo [ERROR] Could not install the scheduled task.
    exit /b 1
)

echo [OK] Task '%TASK_NAME%' installed.
exit /b 0
