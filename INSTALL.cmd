@echo off
setlocal EnableExtensions DisableDelayedExpansion
cd /d "%~dp0"
if errorlevel 1 goto location_failed
if not exist "%~dp0install.ps1" goto missing
if not exist "%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" goto powershell_missing
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -ExecutionPolicy Bypass -File "%~dp0install.ps1"
if errorlevel 1 goto engine_failed
echo.
echo Installation completed. Use the Signal Desk shortcut to start the app.
pause
exit /b 0
:missing
echo [SD-INSTALL-001] install.ps1 is missing. Extract the complete package and try again.
goto failed
:location_failed
echo [SD-INSTALL-001] Could not open the package directory. Extract the complete ZIP to a local folder and try again.
goto failed
:powershell_missing
echo [SD-INSTALL-999] Windows PowerShell is unavailable. Repair Windows PowerShell and try again.
goto failed
:engine_failed
echo [SD-INSTALL-999] The installer did not complete. Use a more specific phase code above when available.
:failed
echo.
echo Installation did not complete. See the exact error code and details above.
pause
exit /b 1
