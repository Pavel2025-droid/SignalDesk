@echo off
setlocal EnableExtensions DisableDelayedExpansion
cd /d "%~dp0"
if errorlevel 1 goto failed
if not exist "%~dp0run.py" goto package_missing

if exist "%~dp0.venv\Scripts\python.exe" (
  "%~dp0.venv\Scripts\python.exe" -I -c "import sys, tkinter; assert sys.version_info >= (3, 11); root=tkinter.Tk(); root.withdraw(); root.destroy()" >nul 2>&1
  if not errorlevel 1 (
    if exist "%~dp0.venv\Scripts\pythonw.exe" (
      start "" /d "%~dp0" "%~dp0.venv\Scripts\pythonw.exe" -E -s "%~dp0run.py"
      exit /b 0
    )
    "%~dp0.venv\Scripts\python.exe" -E -s "%~dp0run.py"
    exit /b
  )
)

rem Skip Microsoft Store execution aliases; only run verified interpreters.
for /f "delims=" %%P in ('where py.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -3 -I -c "import sys, tkinter; assert sys.version_info >= (3, 11); root=tkinter.Tk(); root.withdraw(); root.destroy()" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -3 -E -s "%~dp0run.py"
    exit /b
  )
)
for /f "delims=" %%P in ('where python.exe python3.exe 2^>nul ^| findstr /i /l /v /c:"\Microsoft\WindowsApps"') do (
  "%%P" -I -c "import sys, tkinter; assert sys.version_info >= (3, 11); root=tkinter.Tk(); root.withdraw(); root.destroy()" >nul 2>&1
  if not errorlevel 1 (
    "%%P" -E -s "%~dp0run.py"
    exit /b
  )
)

goto failed

:package_missing
echo [SD-START-002] run.py is missing. Extract the complete ZIP and run INSTALL.cmd again.
pause
exit /b 1

:failed
echo [SD-START-001] Signal Desk could not start. Python 3.11+ with Tcl/Tk is required.
echo Run INSTALL.cmd from the extracted package to install or repair the app.
echo Your existing data and API key are stored separately and will be preserved.
pause
exit /b 1
