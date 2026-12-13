# Per-user startup, no password and no order-enabling parameters.
[CmdletBinding()]
param([switch]$Remove)
Set-StrictMode -Version 2.0
$ErrorActionPreference='Stop'
$taskRoot=[IO.Path]::GetFullPath((Join-Path $env:LOCALAPPDATA 'SignalDesk2_3'))
$taskApp=[IO.Path]::GetFullPath((Join-Path $env:LOCALAPPDATA 'Programs\SignalDesk'))
$taskPython=Join-Path $taskApp '.venv\Scripts\pythonw.exe'
$taskOwner=[Security.Principal.WindowsIdentity]::GetCurrent()
$taskUser=$taskOwner.Name
$taskName='SignalDesk-Analytics-'+$taskOwner.User.Value
$taskDescription='SignalDesk owned per-user analysis recovery; no orders; schema1'
$existing=Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
if ($null -ne $existing) {
    if ($existing.Description -ne $taskDescription -or @($existing.Actions).Count -ne 1 -or
        [string]$existing.Actions[0].Execute -ne $taskPython) {
        throw 'Task name belongs to an unrecognized task. Nothing was changed.'
    }
}
if ($Remove) {
    if ($null -ne $existing) { Unregister-ScheduledTask -TaskName $taskName -Confirm:$false }
    $result=[ordered]@{at_utc=[DateTime]::UtcNow.ToString('o');state='removed';task_name=$taskName}
} else {
    if (-not (Test-Path -LiteralPath $taskPython -PathType Leaf) -or
        -not (Test-Path -LiteralPath (Join-Path $taskApp 'signaldesk\startup.py') -PathType Leaf)) {
        throw 'Install SignalDesk with startup support first.'
    }
    $taskConfig=Get-Content -LiteralPath (Join-Path $taskRoot 'startup_config.json') -Raw | ConvertFrom-Json
    if ($taskConfig.mode -ne 'ANALYSIS_ONLY' -or $taskConfig.enabled -ne $true) {
        throw 'Enable validation/recovery for the analysis profile first.'
    }
    $action=New-ScheduledTaskAction -Execute $taskPython -Argument '-u -B -X utf8 -E -s -m signaldesk.startup --background' -WorkingDirectory $taskApp
    $logon=New-ScheduledTaskTrigger -AtLogOn -User $taskUser
    $periodic=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 5) -RepetitionDuration (New-TimeSpan -Days 3650)
    $principal=New-ScheduledTaskPrincipal -UserId $taskUser -LogonType Interactive -RunLevel Limited
    $settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 2)
    Register-ScheduledTask -TaskName $taskName -Action $action -Trigger @($logon,$periodic) -Principal $principal -Settings $settings -Description $taskDescription -Force | Out-Null
    $verify=Get-ScheduledTask -TaskName $taskName
    if (@($verify.Actions).Count -ne 1 -or $verify.Actions[0].Execute -ne $taskPython) { throw 'Task verification failed.' }
    $result=[ordered]@{at_utc=[DateTime]::UtcNow.ToString('o');state='registered';task_name=$taskName;trigger='current user logon and every 5 minutes while logged in';run_level='Limited';password_stored=$false;trading_enabled=$false}
}
New-Item -ItemType Directory -Path $taskRoot -Force | Out-Null
$result | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $taskRoot 'startup_task.json') -Encoding UTF8
$result | ConvertTo-Json
