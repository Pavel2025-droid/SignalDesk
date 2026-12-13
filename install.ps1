# ASCII source is intentional: compatible with Windows PowerShell 5.1.
[CmdletBinding()]
param()

Set-StrictMode -Version 2.0
$ErrorActionPreference = 'Stop'

function Test-PythonCandidate {
    param([string]$Executable, [string[]]$Arguments = @())
    if (-not $Executable -or $Executable -match '(?i)\\Microsoft\\WindowsApps\\') {
        return $null # App execution aliases can open the Microsoft Store.
    }
    $probe = "import sys; assert sys.version_info >= (3, 11); import tkinter, base64; root=tkinter.Tk(); root.withdraw(); root.destroy(); print('SIGNALDESK_PYTHON=' + base64.b64encode(sys.executable.encode('utf-8')).decode('ascii'))"
    try {
        $output = @(& $Executable @Arguments -I -c $probe 2>$null)
        if ($LASTEXITCODE -ne 0) { return $null }
        $line = @($output | Where-Object { "$_" -like 'SIGNALDESK_PYTHON=*' })
        if ($line.Count -ne 1) { return $null }
        $encoded = ([string]$line[0]).Substring('SIGNALDESK_PYTHON='.Length)
        $actual = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded))
        if (Test-Path -LiteralPath $actual -PathType Leaf) { return $actual }
    } catch {
        return $null
    }
    return $null
}

function Find-Python {
    foreach ($launcher in @(Get-Command py.exe -CommandType Application -All -ErrorAction SilentlyContinue)) {
        foreach ($version in @('-3', '-3.13', '-3.12', '-3.11')) {
            $found = Test-PythonCandidate -Executable $launcher.Source -Arguments @($version)
            if ($found) { return $found }
        }
    }
    foreach ($command in @(Get-Command python.exe, python3.exe -CommandType Application -All -ErrorAction SilentlyContinue)) {
        $found = Test-PythonCandidate -Executable $command.Source
        if ($found) { return $found }
    }
    # PEP 514: rediscover a newly installed per-user Python even when this
    # PowerShell process has inherited an older PATH and no py launcher.
    foreach ($company in @(Get-ChildItem -LiteralPath 'HKCU:\Software\Python' -ErrorAction SilentlyContinue)) {
        foreach ($tag in @(Get-ChildItem -LiteralPath $company.PSPath -ErrorAction SilentlyContinue)) {
            $key = Get-Item -LiteralPath (Join-Path $tag.PSPath 'InstallPath') -ErrorAction SilentlyContinue
            if ($null -eq $key) { continue }
            $executable = [string]$key.GetValue('ExecutablePath', '')
            if (-not $executable) {
                $pythonHome = [string]$key.GetValue('', '')
                if ($pythonHome) { $executable = Join-Path $pythonHome 'python.exe' }
            }
            $found = Test-PythonCandidate -Executable $executable
            if ($found) { return $found }
        }
    }
    return $null
}

function Copy-PackageTree {
    param([string]$From, [string]$To, [string[]]$Extensions)
    if (-not (Test-Path -LiteralPath $From -PathType Container)) { return }
    foreach ($file in @(Get-ChildItem -LiteralPath $From -Recurse -File)) {
        $relative = $file.FullName.Substring($From.Length).TrimStart([char[]]@('\', '/'))
        if ($relative -match '(^|[\\/])(\.git|\.venv|__pycache__|legacy_reference)([\\/]|$)') { continue }
        if ($file.Extension -notin $Extensions) { continue }
        if (($file.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw "Package links are not supported: $($file.FullName)"
        }
        $destination = Join-Path $To $relative
        New-Item -ItemType Directory -Path (Split-Path -Parent $destination) -Force | Out-Null
        Copy-Item -LiteralPath $file.FullName -Destination $destination -Force -ErrorAction Stop
    }
}

function New-AppShortcut {
    param([string]$ShortcutPath, [string]$AppDirectory)
    $shell = New-Object -ComObject WScript.Shell
    $shortcut = $shell.CreateShortcut($ShortcutPath)
    $shortcut.TargetPath = Join-Path $AppDirectory 'START_WINDOWS.bat'
    $shortcut.WorkingDirectory = $AppDirectory
    $shortcut.Description = 'Signal Desk - local research and paper trading'
    $shortcut.Save()
    if (-not (Test-Path -LiteralPath $ShortcutPath -PathType Leaf)) {
        throw "Could not create shortcut: $ShortcutPath"
    }
}

$stage = $null
$backup = $null
$target = $null
$published = $false
$completed = $false
$currentCode = 'SD-INSTALL-999'
try {
    $currentCode = 'SD-INSTALL-001'
    if (-not $env:LOCALAPPDATA) { throw 'LOCALAPPDATA is unavailable. Run this installer in your Windows user account.' }
    $source = [IO.Path]::GetFullPath($PSScriptRoot).TrimEnd('\')
    $target = [IO.Path]::GetFullPath((Join-Path $env:LOCALAPPDATA 'Programs\SignalDesk')).TrimEnd('\')
    if ($source.Equals($target, [StringComparison]::OrdinalIgnoreCase) -or
        $source.StartsWith($target + '\', [StringComparison]::OrdinalIgnoreCase) -or
        $target.StartsWith($source + '\', [StringComparison]::OrdinalIgnoreCase)) {
        throw 'The package must be extracted outside the installation directory. No files were copied.'
    }
    foreach ($required in @('run.py', 'START_WINDOWS.bat', 'requirements.txt', 'signaldesk\live.py', 'signaldesk\live_store.py', 'signaldesk\market_ui.py', 'signaldesk\instance.py', 'signaldesk\app.py', 'signaldesk\core.py', 'signaldesk\assistant_ui.py', 'signaldesk\analysis.py', 'signaldesk\credentials.py', 'signaldesk\errors.py', 'SETUP_TELEGRAM.cmd', 'START_TELEGRAM.cmd', 'STOP_TELEGRAM.cmd', 'UPDATE_STATISTICS.cmd')) {
        if (-not (Test-Path -LiteralPath (Join-Path $source $required) -PathType Leaf)) {
            throw "Incomplete package: $required is missing. Extract the complete ZIP first."
        }
    }
    if ((Test-Path -LiteralPath $target) -and
        (-not (Test-Path -LiteralPath (Join-Path $target 'run.py') -PathType Leaf) -or
         -not (Test-Path -LiteralPath (Join-Path $target 'signaldesk') -PathType Container))) {
        throw "The destination exists but is not a recognized Signal Desk installation: $target"
    }

    $currentCode = 'SD-INSTALL-002'
    Write-Host 'Checking Python 3.11 or newer, including Tcl/Tk...'
    $python = Find-Python
    if (-not $python) {
        $winget = Get-Command winget.exe -CommandType Application -ErrorAction SilentlyContinue
        if ($null -eq $winget) {
            throw 'Python 3.11+ with Tcl/Tk is required. Install the official Windows Python installer from https://www.python.org/downloads/windows/ for your user account, include Tcl/Tk, then run INSTALL.cmd again. Alternatively, install Microsoft App Installer to provide winget. No browser was opened.'
        }
        Write-Host 'Installing the official Python.Python.3.13 package from the winget source for this user...'
        $previousErrorAction = $ErrorActionPreference
        try {
            # Native stderr in Windows PowerShell 5.1 must not prevent the
            # mandatory rediscovery (winget may report an existing package).
            $ErrorActionPreference = 'Continue'
            & $winget.Source install --id Python.Python.3.13 --exact --source winget --scope user --accept-package-agreements --accept-source-agreements --disable-interactivity
            $wingetExit = $LASTEXITCODE
        } finally {
            $ErrorActionPreference = $previousErrorAction
        }
        $env:Path = [Environment]::GetEnvironmentVariable('Path', 'Machine') + ';' + [Environment]::GetEnvironmentVariable('Path', 'User')
        $python = Find-Python
        if (-not $python) {
            throw "Python with Tcl/Tk was not found after winget (exit $wingetExit). Install or modify the official Python 3.11+ installation from https://www.python.org/downloads/windows/; include Tcl/Tk, then retry INSTALL.cmd. Your existing application and data were not changed."
        }
    }
    Write-Host "Using Python: $python"
    Write-Host "Application directory: $target"
    Write-Host "Existing database stays in: $(Join-Path $env:LOCALAPPDATA 'SignalDesk2_3')"
    Write-Host 'Saved API keys stay in the current user Windows Credential Manager.'

    $currentCode = 'SD-INSTALL-003'
    $parent = Split-Path -Parent $target
    New-Item -ItemType Directory -Path $parent -Force | Out-Null
    $stage = $target + '.staging-' + [Guid]::NewGuid().ToString('N')
    New-Item -ItemType Directory -Path $stage | Out-Null
    # Explicit allowlist. Do not copy a repository, virtual environment, secrets,
    # bytecode caches, legacy_reference, or the installer's own working files.
    foreach ($name in @('run.py', 'START_WINDOWS.bat', 'requirements.txt', 'SETUP_TELEGRAM.cmd', 'START_TELEGRAM.cmd', 'STOP_TELEGRAM.cmd', 'UPDATE_STATISTICS.cmd', 'setup_autostart.ps1')) {
        Copy-Item -LiteralPath (Join-Path $source $name) -Destination (Join-Path $stage $name) -Force -ErrorAction Stop
    }
    # Preserve release identity when installing an exported package.
    foreach ($metadataName in @('BUILD_INFO.json', 'MANIFEST.sha256')) {
        $metadataSource = Join-Path $source $metadataName
        if (Test-Path -LiteralPath $metadataSource -PathType Leaf) {
            Copy-Item -LiteralPath $metadataSource -Destination (Join-Path $stage $metadataName) -Force -ErrorAction Stop
        }
    }
    foreach ($document in @(Get-ChildItem -LiteralPath $source -File -Filter '*.md')) {
        Copy-Item -LiteralPath $document.FullName -Destination (Join-Path $stage $document.Name) -Force -ErrorAction Stop
    }
    Copy-PackageTree -From (Join-Path $source 'signaldesk') -To (Join-Path $stage 'signaldesk') -Extensions @('.py')
    Copy-PackageTree -From (Join-Path $source 'tests') -To (Join-Path $stage 'tests') -Extensions @('.py')
    Copy-PackageTree -From (Join-Path $source 'reports') -To (Join-Path $stage 'reports') -Extensions @('.md', '.json', '.csv', '.sqlite3')
    Copy-PackageTree -From (Join-Path $source 'samples') -To (Join-Path $stage 'samples') -Extensions @('.csv', '.txt')
    Copy-PackageTree -From (Join-Path $source 'docs') -To (Join-Path $stage 'docs') -Extensions @('.md', '.txt', '.html', '.pdf')
    $syntaxCheck = "import ast, pathlib, sys; root=pathlib.Path(sys.argv[1]); files=[root/'run.py']+list((root/'signaldesk').rglob('*.py')); [ast.parse(p.read_text(encoding='utf-8-sig'),filename=str(p)) for p in files]; sys.path.insert(0,str(root)); import signaldesk.app"
    & $python -I -c $syntaxCheck $stage
    if ($LASTEXITCODE -ne 0) { throw 'The copied application failed its syntax/import check. The previous installation is unchanged.' }

    if (Test-Path -LiteralPath $target) {
        $backup = $target + '.previous-' + [Guid]::NewGuid().ToString('N')
        Move-Item -LiteralPath $target -Destination $backup -ErrorAction Stop
    }
    Move-Item -LiteralPath $stage -Destination $target -ErrorAction Stop
    $stage = $null
    $published = $true
    $currentCode = 'SD-INSTALL-004'
    # Create the venv in its final directory: activation paths must not point
    # to a staging directory. Install the pinned live-feed dependency here.
    & $python -I -m venv (Join-Path $target '.venv')
    if ($LASTEXITCODE -ne 0) { throw 'Could not create the local Python environment.' }
    $venvPython = Join-Path $target '.venv\Scripts\python.exe'
    if (-not (Test-PythonCandidate -Executable $venvPython)) {
        throw 'The local Python environment failed its version/Tcl/Tk check.'
    }
    Write-Host 'Installing the pinned WebSocket dependency from PyPI...'
    & $venvPython -I -m pip install --disable-pip-version-check --only-binary=:all: --no-deps -r (Join-Path $target 'requirements.txt')
    if ($LASTEXITCODE -ne 0) { throw 'Could not install the pinned WebSocket dependency. Check access to PyPI and retry.' }
    & $venvPython -I -c "import websocket, importlib.metadata; assert importlib.metadata.version('websocket-client') == '1.9.2'"
    if ($LASTEXITCODE -ne 0) { throw 'The WebSocket dependency failed its import/version check.' }

    # Shortcut failures do not damage an otherwise usable installation.
    $currentCode = 'SD-INSTALL-005'
    foreach ($folder in @([Environment]::GetFolderPath('Desktop'), [Environment]::GetFolderPath('Programs'))) {
        if (-not $folder) { Write-Warning '[SD-INSTALL-005] A shortcut folder is unavailable; use START_WINDOWS.bat in the application directory.'; continue }
        try {
            New-Item -ItemType Directory -Path $folder -Force | Out-Null
            New-AppShortcut -ShortcutPath (Join-Path $folder 'Signal Desk.lnk') -AppDirectory $target
        } catch {
            Write-Warning "[SD-INSTALL-005] Could not create a shortcut in $folder. Start the app using START_WINDOWS.bat. $($_.Exception.Message)"
        }
    }
    $currentCode = 'SD-INSTALL-999'
    $completed = $true
    if ($backup) {
        Write-Host "Previous installation preserved at: $backup"
        Write-Host 'After checking the new version, you may remove that backup manually.'
    }
    Write-Host 'Signal Desk is installed. No automatic startup or remote access was configured.'
    exit 0
} catch {
    $failure = $_.Exception.Message
    # A failed update restores the previous application. Never touch the
    # separate SignalDesk2_3 data directory (database, settings, or API key).
    if (-not $completed) {
        try {
            if ($published -and $target -and (Test-Path -LiteralPath $target)) {
                Remove-Item -LiteralPath $target -Recurse -Force -ErrorAction Stop
            }
            if ($backup -and (Test-Path -LiteralPath $backup) -and -not (Test-Path -LiteralPath $target)) {
                Move-Item -LiteralPath $backup -Destination $target -ErrorAction Stop
            }
        } catch {
            Write-Warning "[SD-INSTALL-999] Automatic restoration could not finish. Your previous application is preserved at $backup. $($_.Exception.Message)"
        }
    }
    if ($stage -and (Test-Path -LiteralPath $stage)) {
        try { Remove-Item -LiteralPath $stage -Recurse -Force -ErrorAction Stop }
        catch { Write-Warning "[$currentCode] Temporary package files remain at $stage" }
    }
    Write-Host "[$currentCode] Installation failed: $failure" -ForegroundColor Red
    exit 1
}
