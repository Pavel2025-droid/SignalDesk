@echo off
setlocal EnableExtensions DisableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
if errorlevel 1 goto failed
if not exist "%~dp0signaldesk\telegram_notify.py" goto failed
if exist "%LOCALAPPDATA%\Programs\SignalDesk\.venv\Scripts\python.exe" (
  "%LOCALAPPDATA%\Programs\SignalDesk\.venv\Scripts\python.exe" -X utf8 -E -s -m signaldesk.telegram_notify --stop
  goto finished_direct
)
if exist "%~dp0.venv\Scripts\python.exe" (
  "%~dp0.venv\Scripts\python.exe" -X utf8 -E -s -m signaldesk.telegram_notify --stop
  goto finished_direct
)
for /f "delims=" %%P in ('where py.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -3 -I -c "import sys; assert sys.version_info >= (3, 11)" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -3 -X utf8 -E -s -m signaldesk.telegram_notify --stop
    goto finished_direct
  )
)
for /f "delims=" %%P in ('where python.exe python3.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -I -c "import sys; assert sys.version_info >= (3, 11)" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -X utf8 -E -s -m signaldesk.telegram_notify --stop
    goto finished_direct
  )
)
:failed
echo Telegram requires Python 3.11+ and the complete SignalDesk project.
pause
exit /b 1
:finished_direct
set "SETUP_RESULT=%ERRORLEVEL%"
:finished
pause
exit /b %SETUP_RESULT%
