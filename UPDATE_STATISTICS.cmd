@echo off
setlocal EnableExtensions DisableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
if errorlevel 1 goto failed
if not exist "%~dp0signaldesk\trade_report.py" goto failed
if exist "%~dp0.venv\Scripts\python.exe" (
  "%~dp0.venv\Scripts\python.exe" -B -X utf8 -E -s -m signaldesk.trade_report --output-dir "%~dp0reports\trades"
  goto finished
)
if exist "%LOCALAPPDATA%\Programs\SignalDesk\.venv\Scripts\python.exe" (
  "%LOCALAPPDATA%\Programs\SignalDesk\.venv\Scripts\python.exe" -B -X utf8 -E -s -m signaldesk.trade_report --output-dir "%~dp0reports\trades"
  goto finished
)
for /f "delims=" %%P in ('where py.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -3 -I -c "import sys; assert sys.version_info >= (3, 11)" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -3 -B -X utf8 -E -s -m signaldesk.trade_report --output-dir "%~dp0reports\trades"
    goto finished
  )
)
for /f "delims=" %%P in ('where python.exe python3.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -I -c "import sys; assert sys.version_info >= (3, 11)" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -B -X utf8 -E -s -m signaldesk.trade_report --output-dir "%~dp0reports\trades"
    goto finished
  )
)
:failed
echo Statistics require Python 3.11+ and the complete SignalDesk project.
pause
exit /b 1
:finished
set "REPORT_RESULT=%ERRORLEVEL%"
echo.
echo The report is saved in reports\trades. See TRADE_STATISTICS_RU.md.
pause
exit /b %REPORT_RESULT%
